using System;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Support;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>
/// On a three-node cluster with automatic failover on, the leader probe finds the leader at run time, sees an election as soon as one runs,
/// and the failover timeline records the phases of a leader change in order.
/// </summary>
public abstract class ClusterLeaderProbeFixture : NodeIntegrationTestBase
{
    private protected const string Group = "node-a";

    /// <summary>Bounds every wait; the timing below elects within seconds, the rest absorbs a loaded machine.</summary>
    private protected static readonly TimeSpan Bound = TimeSpan.FromSeconds(90);

    private protected static readonly string[] Three = ["node-a", "node-b", "node-c"];

    private protected static readonly TestElectionTiming Timing = new() { JitterSeed = 7UL };

    private protected static IntegrationStartOptions Options(string scope, PartitionFabric? fabric = null) => new()
    {
        ReplicaCount = 3,
        UsePersistence = true,
        ExtraScope = scope,
        AutomaticFailoverEnabled = true,
        QuorumReadsEnabled = true,
        ElectionTiming = Timing,
        PartitionFabric = fabric,
    };
}
