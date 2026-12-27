using System;
using System.Numerics;
using System.Runtime.InteropServices;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Replication;

/// <summary>Defines the voting slots required by a stable or joint Raft configuration.</summary>
/// <remarks>Each bit identifies one distinct member in the group's slot table. Learners have no voter bit.</remarks>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly record struct ReplicaVotingConfiguration
{
    internal const int MaximumSlots = 64;

    internal ReplicaVotingConfiguration(int slotCount, ulong oldVoters, ulong newVoters)
    {
        var knownSlots = SlotsMask(slotCount);
        if (oldVoters == 0 || (oldVoters & ~knownSlots) != 0)
            throw new ArgumentException("The old voter set must contain only known member slots.", nameof(oldVoters));
        if (newVoters == 0 || (newVoters & ~knownSlots) != 0)
            throw new ArgumentException("The new voter set must contain only known member slots.", nameof(newVoters));

        SlotCount = slotCount;
        OldVoters = oldVoters;
        NewVoters = newVoters;
        OldMajority = Majority(oldVoters);
        NewMajority = Majority(newVoters);
    }

    internal int NewMajority { get; }

    internal ulong NewVoters { get; }

    internal int OldMajority { get; }

    internal ulong OldVoters { get; }

    internal int SlotCount { get; }

    internal ulong Voters => OldVoters | NewVoters;

    internal static ReplicaVotingConfiguration Stable(int slotCount)
    {
        var slots = SlotsMask(slotCount);
        return new ReplicaVotingConfiguration(slotCount, slots, slots);
    }

    internal ulong CommittableIndex(Span<ulong> indexes)
    {
        if (OldVoters == NewVoters && BitOperations.PopCount(OldVoters) == indexes.Length)
        {
            indexes.Sort();
            return indexes[^OldMajority];
        }

        var oldIndex = QuorumIndex(indexes, OldVoters, OldMajority);
        return OldVoters == NewVoters ? oldIndex : Math.Min(oldIndex, QuorumIndex(indexes, NewVoters, NewMajority));
    }

    internal bool Contains(int slot) => slot >= 0 && slot < SlotCount && (Voters & (1UL << slot)) != 0;

    internal bool HasQuorum(ulong approvals) => OldVoters != 0 && BitOperations.PopCount(approvals & OldVoters) >= OldMajority &&
                                                (OldVoters == NewVoters || BitOperations.PopCount(approvals & NewVoters) >= NewMajority);

    private static int Majority(ulong voters) => (BitOperations.PopCount(voters) / 2) + 1;

    private static ulong QuorumIndex(ReadOnlySpan<ulong> indexes, ulong voters, int majority)
    {
        Span<ulong> votes = stackalloc ulong[BitOperations.PopCount(voters)];
        var i = 0;
        while (voters != 0)
        {
            var slot = BitOperations.TrailingZeroCount(voters);
            votes[i++] = indexes[slot];
            voters &= voters - 1;
        }

        votes.Sort();
        return votes[^majority];
    }

    private static ulong SlotsMask(int slotCount)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(slotCount, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(slotCount, MaximumSlots);
        return ulong.MaxValue >> (MaximumSlots - slotCount);
    }
}
