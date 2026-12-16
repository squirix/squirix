using System;
using System.Runtime.InteropServices;

namespace Squirix.Server.LocalCache.Acorin;

/// <summary>Clean copies of small backing records that could not enter a resident slot.</summary>
internal sealed class ScratchReadCache
{
    /// <summary>Includes the entry table, cursors and array headers in addition to the payloads.</summary>
    private const long Charge = 2L << 20;
    private const int Buckets = 256;
    private const int Ways = 4;
    private const int AdmissionInterval = 2 * Ways;
    private const int MaximumRecordBytes = 1536;
    private readonly Entry[] _entries = new Entry[Buckets * Ways];
    private readonly Admission[] _admission = new Admission[Buckets];
    private readonly int _stripeMask;

    private ScratchReadCache(int stripes)
    {
        _stripeMask = stripes - 1;
    }

    internal static ScratchReadCache? CreateIfAffordable(int stripes, ref long available)
    {
        if (available < Charge || stripes > Buckets)
            return null;

        available -= Charge;
        return new ScratchReadCache(stripes);
    }

    internal ArraySegment<byte> Find(int home, ulong hash, ReadOnlySpan<byte> key)
    {
        var index = IndexOf(Bucket(home, hash), hash, key);
        if (index < 0)
            return default;

        var record = _entries[index].Record;
        return new ArraySegment<byte>(record, key.Length, record.Length - key.Length);
    }

    internal void Remember(int home, ulong hash, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value)
    {
        if (key.Length > MaximumRecordBytes - value.Length)
            return;

        var bucket = Bucket(home, hash);
        if (IndexOf(bucket, hash, key) >= 0)
            return;

        var index = SelectSlot(bucket, hash);
        if (index < 0)
            return;

        // Owned readers can retain the array after eviction. Never reuse its contents.
        var record = GC.AllocateUninitializedArray<byte>(key.Length + value.Length);
        key.CopyTo(record);
        value.CopyTo(record.AsSpan(key.Length));
        _entries[index] = new Entry(hash, key.Length, record);
    }

    internal void Forget(int home, ulong hash, ReadOnlySpan<byte> key)
    {
        var index = IndexOf(Bucket(home, hash), hash, key);
        if (index >= 0)
            _entries[index] = default;
    }

    private int Bucket(int home, ulong hash) =>
        (home & _stripeMask) | (int.CreateTruncating(hash >> 32) & (Buckets - 1) & ~_stripeMask);

    private int SelectSlot(int bucket, ulong hash)
    {
        ref var state = ref _admission[bucket];
        var first = bucket * Ways;
        for (var i = 0; i < Ways; i++)
        {
            var way = (state.Next + i) & (Ways - 1);
            if (_entries[first + way].Record == null)
            {
                state.Next = (way + 1) & (Ways - 1);
                state.Skipped = 0;
                return first + way;
            }
        }

        // A cyclic scan would otherwise replace every copy before its next hit.
        // Give a returning candidate priority, but allow progress on a changing working set.
        if (state.Skipped < AdmissionInterval - 1 && (state.Skipped == 0 || state.LastHash != hash))
        {
            state.LastHash = hash;
            state.Skipped++;
            return -1;
        }

        var victim = first + state.Next;
        state.Next = (state.Next + 1) & (Ways - 1);
        state.Skipped = 0;
        return victim;
    }

    private int IndexOf(int bucket, ulong hash, ReadOnlySpan<byte> key)
    {
        var first = bucket * Ways;
        for (var i = first; i < first + Ways; i++)
        {
            ref readonly var entry = ref _entries[i];
            if (entry.Record != null && entry.Hash == hash && entry.KeyLength == key.Length && key.SequenceEqual(entry.Record.AsSpan(0, key.Length)))
                return i;
        }

        return -1;
    }

    private readonly record struct Entry(ulong Hash, int KeyLength, byte[] Record);

    [StructLayout(LayoutKind.Auto)]
    private struct Admission
    {
        internal ulong LastHash;
        internal int Next;
        internal int Skipped;
    }
}
