using System.Collections.Generic;
using System.Threading;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Cluster.Replication;

/// <summary>AppendEntries payload submitted for transmission or delivered by the peer, excluding framing and replies.</summary>
internal sealed class ReplicaTraffic
{
    private ReplicaGroupRegistry? _registry;

    internal void Observe(ReplicaGroupRegistry registry) => Volatile.Write(ref _registry, registry);

    internal void Sending(string group, IReadOnlyList<FollowerLogEntry> entries)
    {
        if (entries.Count > 0 && Volatile.Read(ref _registry)?.TryGetLog(group, out var log) == true && log is FollowerLog local)
            Record(local.Resources, entries);
    }

    internal static void Record(GroupResourceCounters counters, IReadOnlyList<FollowerLogEntry> entries)
    {
        long ordinary = 0;
        long transfer = 0;
        for (int i = 0; i < entries.Count; i++)
        {
            var entry = entries[i];
            if (ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan))
                transfer += entry.PayloadSpan.Length;
            else
                ordinary += entry.PayloadSpan.Length;
        }

        counters.RecordReplication(ordinary, transfer);
    }
}

internal interface IReplicaTrafficSource
{
    ReplicaTraffic Traffic { get; }
}
