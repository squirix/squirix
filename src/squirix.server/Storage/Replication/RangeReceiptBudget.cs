using System;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;

namespace Squirix.Server.Storage.Replication;

/// <summary>Encoded receipt bodies. Reserve the other half of a snapshot for ownership, imports and cache policies.</summary>
internal readonly record struct RangeReceiptBudget(int Count, long Bytes)
{
    internal const int MaximumBytes = GroupSnapshotStore.DefaultMaxSnapshotBytes / 2;

    internal static RangeReceiptBudget Of(ReadOnlySpan<GroupIdempotencyRecord> records)
    {
        long bytes = 0;
        foreach (ref readonly var record in records)
            bytes += RangeRetryCheckpoint.Measure(in record);
        return new(records.Length, bytes);
    }

    internal RangeReceiptBudget Add(RangeReceiptBudget other) =>
        new(checked(Count + other.Count), checked(Bytes + other.Bytes));

    internal bool Fits(long maximumBytes = MaximumBytes, int maximumCount = PolicyOptions.RfIdempotencyMaxInFlightRecords) =>
        Count >= 0 && Count <= maximumCount && Bytes >= 0 && Bytes <= maximumBytes;

    // The origin table is a distinct snapshot field and uses the wire collection bound.
    internal bool FitsImports(int imported, RangeReceiptBudget pending, int maximum = WireReader.MaxItems) =>
        (long)imported + pending.Count + Count <= maximum;
}
