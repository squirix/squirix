using System;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>
/// On a three-node cluster with automatic failover on, the leader probe finds the leader at run time, sees an election as soon as one runs,
/// and the failover timeline records the phases of a leader change in order.
/// </summary>
[ExecutionPriority(Priority.High)]
public sealed partial class ClusterLeaderProbeTests : NodeIntegrationTestBase
{
    private const string Group = "node-a";

    /// <summary>Bounds every wait; the timing below elects within seconds, the rest absorbs a loaded machine.</summary>
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(90);

    private static readonly string[] Three = ["node-a", "node-b", "node-c"];

    private static readonly TestElectionTiming Timing = new() { JitterSeed = 7UL };

    private static IntegrationStartOptions Options(string scope, PartitionFabric? fabric = null) => new()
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
