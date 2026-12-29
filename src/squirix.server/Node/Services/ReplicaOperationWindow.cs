using System;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>First admission of a dynamic mutation after the replicated outcome lookup missed.</summary>
internal static class ReplicaOperationWindow
{
    /// <summary>Bounds first admission to less than retention minus the inter-node clock allowance.</summary>
    /// <param name="operationId">Canonical wire identity of the mutation.</param>
    /// <param name="now">Time on the admitting leader.</param>
    /// <param name="floor">Latest discarded operation timestamp in the interval, inclusive.</param>
    /// <returns>Whether the identity may still start a new mutation.</returns>
    internal static bool CanStart(string operationId, DateTimeOffset now, long floor = -1)
    {
        var issued = RangeRejectionFloor.IssuedAt(operationId);
        if (issued <= floor)
            return false;

        var age = now.ToUnixTimeMilliseconds() - issued;
        var skew = PolicyOptions.RfIdempotencyClockSkewAllowance.Ticks / TimeSpan.TicksPerMillisecond;
        var retention = PolicyOptions.RfIdempotencyMinRetentionTicks / TimeSpan.TicksPerMillisecond;

        // Allow a client ahead by one skew and a slower successor by another. The expiry boundary is exclusive.
        return age >= -skew && age < retention - (2 * skew);
    }
}
