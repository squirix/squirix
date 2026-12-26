using System;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Storage.Replication;

/// <summary>Encoded receipt bodies. Reserve the other half of a snapshot for ownership, imports and cache policies.</summary>
/// <param name="Count">The receipt count.</param>
/// <param name="Bytes">The encoded receipt size in bytes.</param>
[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeReceiptBudget(int Count, long Bytes)
{
    internal const int MaximumCount = 1 << 19;
    internal const int MaximumBytes = GroupSnapshotStore.DefaultMaxSnapshotBytes / 2;

    internal static RangeReceiptBudget Of(ReadOnlySpan<GroupIdempotencyRecord> records)
    {
        long bytes = 0;
        foreach (ref readonly var record in records)
            bytes += RangeRetryCheckpoint.Measure(in record);
        return new RangeReceiptBudget(records.Length, bytes);
    }

    internal RangeReceiptBudget Add(RangeReceiptBudget other) =>
        new(checked(Count + other.Count), checked(Bytes + other.Bytes));

    internal bool Fits(long maximumBytes = MaximumBytes, int maximumCount = MaximumCount) =>
        Count >= 0 && Count <= maximumCount && Bytes >= 0 && Bytes <= maximumBytes;

    /// <summary>The origin table is a distinct snapshot field and uses the wire collection bound.</summary>
    /// <param name="imported">The number of imported records.</param>
    /// <param name="pending">The budget reserved for pending imports.</param>
    /// <param name="maximum">The upper limit.</param>
    /// <returns>Whether the pending receipts fit in the configured budget.</returns>
    internal bool FitsImports(int imported, RangeReceiptBudget pending, int maximum = WireReader.MaxItems) =>
        long.CreateChecked(imported) + pending.Count + Count <= maximum;
}
