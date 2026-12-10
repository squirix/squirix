using System;
using System.Threading;
using Microsoft.Win32.SafeHandles;

namespace Squirix.Server.LocalCache.Acorin;

/// <summary>Entries refer to immutable bytes in an append-only value file. Compaction opens a new file.</summary>
internal sealed class LargeValueCache
{
    internal const long Charge = (3L * Maximum) + 4096;
    private const int Maximum = 1 << 20;

    private const int Minimum = Maximum / 4;

    private readonly Entry[] _entries = [new(), new(), new()];

    private readonly Lock _gate = new();

    private readonly (SafeFileHandle? File, long Offset)[] _seen = new (SafeFileHandle?, long)[32];

    private long _clock;

    internal long Hits { get; private set; }

    internal void Add(SafeFileHandle file, long offset, ulong hash, ReadOnlySpan<byte> value)
    {
        if (value.Length is < Minimum or > Maximum)
            return;
        Entry? victim = null;
        lock (_gate)
        {
            ref var prior = ref _seen[int.CreateTruncating(hash >> 32) & 31];
            if (prior.File != file || prior.Offset != offset)
            {
                prior = (file, offset);
                return;
            }

            foreach (var entry in _entries)
            {
                if (entry.File == file && entry.Offset == offset && entry.Size == value.Length)
                    return;
                if (entry is { Loading: false, Readers: 0 } && (victim == null || entry.Stamp < victim.Stamp))
                    victim = entry;
            }

            if (victim == null)
                return;
            victim.Data ??= GC.AllocateUninitializedArray<byte>(Maximum);
            victim.Loading = true;
            victim.File = file;
            victim.Offset = offset;
            victim.Size = value.Length;
        }

        var copied = false;
        try
        {
            value.CopyTo(victim.Data);
            copied = true;
        }
        finally
        {
            lock (_gate)
            {
                if (copied)
                    victim.Stamp = ++_clock;
                else
                    victim.File = null;

                victim.Loading = false;
            }
        }
    }

    internal bool TryRead(SafeFileHandle file, long offset, Span<byte> destination)
    {
        if (destination.Length is < Minimum or > Maximum)
            return false;
        Entry? match = null;
        lock (_gate)
        {
            foreach (var entry in _entries)
            {
                if (entry.Loading || entry.File != file || entry.Offset != offset || entry.Size != destination.Length)
                    continue;
                match = entry;
                entry.Readers++;
                entry.Stamp = ++_clock;
                Hits++;
                break;
            }
        }

        if (match == null)
            return false;
        try
        {
            match.Data!.AsSpan(0, destination.Length).CopyTo(destination);
        }
        finally
        {
            lock (_gate)
                match.Readers--;
        }

        return true;
    }

    private sealed class Entry
    {
        private int _readers;

        internal byte[]? Data { get; set; }

        internal SafeFileHandle? File { get; set; }

        internal bool Loading { get; set; }

        internal long Offset { get; set; }

        internal ref int Readers => ref _readers;

        internal int Size { get; set; }

        internal long Stamp { get; set; }
    }
}
