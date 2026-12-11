using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Numerics;

namespace Squirix.Tools;

/// <summary>Builds replayable fault plans using the original integer-seeded shuffle.</summary>
internal static class ChaosSchedule
{
    private static readonly string[] Faults = ["graceful-stop", "kill", "pause", "partition", "bridge", "one-way", "latency", "clock", "disk-full"];

    /// <summary>Builds a fault plan for a scenario.</summary>
    /// <param name="seed">The integer seed recorded in the evidence.</param>
    /// <param name="replicas">The cluster size.</param>
    /// <param name="scenario">The scenario receiving the plan.</param>
    /// <returns>Fault kinds and node order in execution order.</returns>
    internal static List<(string Kind, int[] Nodes)> Build(BigInteger seed, int replicas, string scenario)
    {
        if (string.Equals(scenario, "disk-recovery", StringComparison.Ordinal))
            return [("disk-full", replicas == 3 ? [1, 0, 2] : [1, 0, 2, 3, 4])];

        var random = new ReplayRandom(seed);
        string[] faults = [.. Faults];
        random.Shuffle(faults.AsSpan());
        var steps = new List<(string Kind, int[] Nodes)>();
        foreach (var kind in faults)
        {
            var nodes = new int[replicas];
            for (var index = 0; index < nodes.Length; index++)
                nodes[index] = index;

            random.Shuffle(nodes.AsSpan());
            if (!IsLeaderExit(scenario) || IsExit(kind))
                steps.Add((kind, nodes));
        }

        return steps;
    }

    /// <summary>Reports whether the scenario exercises process exit only.</summary>
    /// <param name="scenario">The scenario name.</param>
    /// <returns>True for either leader exit scenario.</returns>
    internal static bool IsLeaderExit(string scenario) =>
        string.Equals(scenario, "leader-exit", StringComparison.Ordinal) || string.Equals(scenario, "leader-dns-loss", StringComparison.Ordinal);

    /// <summary>Reports whether a fault stops the process.</summary>
    /// <param name="kind">The fault kind.</param>
    /// <returns>True when the fault stops or kills a process.</returns>
    internal static bool IsExit(string kind) =>
        string.Equals(kind, "graceful-stop", StringComparison.Ordinal) || string.Equals(kind, "kill", StringComparison.Ordinal);

    /// <summary>Preserves integer seed replay for existing chaos histories.</summary>
    private sealed class ReplayRandom
    {
        private const int Size = 624;
        private const int Offset = 397;
        private readonly uint[] state = new uint[Size];
        private int index = Size;

        internal ReplayRandom(BigInteger seed)
        {
            var bytes = BigInteger.Abs(seed).ToByteArray(true);
            var count = (bytes.Length + 3) / 4;
            var words = new uint[count];
            var i = 0;
            for (; i < bytes.Length / 4; i++)
                words[i] = BinaryPrimitives.ReadUInt32LittleEndian(bytes.AsSpan(i * 4, 4));

            for (var offset = i * 4; offset < bytes.Length; offset++)
                words[i] |= uint.CreateChecked(bytes[offset]) << ((offset % 4) * 8);

            this.InitializeState();
            var stateIndex = 1;
            uint wordIndex = 0;
            for (var remaining = Math.Max(Size, words.Length); remaining > 0; remaining--)
            {
                var previous = this.state[stateIndex - 1];
                this.state[stateIndex] = unchecked((this.state[stateIndex] ^ ((previous ^ (previous >> 30)) * 1664525U)) + words[wordIndex] + wordIndex);
                this.Advance(ref stateIndex);
                wordIndex++;
                if (wordIndex == words.Length)
                    wordIndex = 0;
            }

            for (var remaining = Size - 1; remaining > 0; remaining--)
            {
                var previous = this.state[stateIndex - 1];
                this.state[stateIndex] = unchecked((this.state[stateIndex] ^ ((previous ^ (previous >> 30)) * 1566083941U)) - uint.CreateChecked(stateIndex));
                this.Advance(ref stateIndex);
            }

            this.state[0] = 0x80000000U;
        }

        internal void Shuffle<T>(Span<T> values)
        {
            for (var i = values.Length - 1; i > 0; i--)
            {
                var limit = i + 1;
                var bits = BitOperations.Log2(uint.CreateChecked(limit)) + 1;
                int choice;
                do
                    choice = int.CreateChecked(this.Next() >>> (32 - bits));
                while (choice >= limit);

                (values[i], values[choice]) = (values[choice], values[i]);
            }
        }

        private void InitializeState()
        {
            this.state[0] = 19650218;
            for (uint i = 1; i < Size; i++)
            {
                var previous = this.state[i - 1];
                this.state[i] = unchecked((1812433253U * (previous ^ (previous >> 30))) + i);
            }
        }

        private void Advance(ref int position)
        {
            position++;
            if (position == Size)
            {
                this.state[0] = this.state[^1];
                position = 1;
            }
        }

        private uint Next()
        {
            if (this.index == Size)
            {
                for (var i = 0; i < Size; i++)
                {
                    var bits = (this.state[i] & 0x80000000U) | (this.state[(i + 1) % Size] & 0x7fffffffU);
                    var odd = (bits & 1U) == 0 ? 0U : 0x9908b0dfU;
                    this.state[i] = this.state[(i + Offset) % Size] ^ (bits >> 1) ^ odd;
                }

                this.index = 0;
            }

            var value = this.state[this.index++];
            value ^= value >> 11;
            value ^= (value << 7) & 0x9d2c5680U;
            value ^= (value << 15) & 0xefc60000U;
            return value ^ (value >> 18);
        }
    }
}
