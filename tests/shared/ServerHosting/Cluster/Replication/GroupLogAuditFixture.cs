using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Snapshot;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Support;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>
/// On a three-node cluster with automatic failover on, the group log audit passes for writes committed once, retried under the same
/// operation identifier, and continued under a new leader after the first one stops.
/// </summary>
public abstract class GroupLogAuditFixture : NodeIntegrationTestBase
{
    private protected const string Group = "node-a";

    private protected const string Scope = "log-audit";

    /// <summary>Bounds every wait; the timing below elects within seconds, the rest absorbs a loaded machine.</summary>
    private protected static readonly TimeSpan Bound = TimeSpan.FromSeconds(90);

    private protected static readonly string[] Three = ["node-a", "node-b", "node-c"];

    /// <summary>Commits one write through the committers of a node with authority, retrying while the group is not ready to take it.</summary>
    /// <param name="probe">The leader probe whose ledger checks election safety on every attempt.</param>
    /// <param name="node">The node with authority.</param>
    /// <param name="key">A key of the group.</param>
    /// <param name="operationId">The operation identifier every attempt carries, so a retry never writes twice.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <param name="value">Optional payload for pressure tests.</param>
    /// <returns>A task that completes once the write committed.</returns>
    private protected static Task CommitAsync(
        ClusterLeaderProbe<IntegrationStartOptions> probe,
        ITestNodeHost node,
        string key,
        string operationId,
        CancellationToken cancellationToken,
        string? value = null) => probe.Ledger(Group).UntilValueAsync(
        (Committers: node.GetRequiredService<ReplicaGroupCommitters>(), Key: key, OperationId: operationId, Value: value ?? operationId),
        static async (write, token) =>
        {
            try
            {
                await write.Committers.ForKey(Scope, write.Key).CommitSetAsync(
                    write.OperationId,
                    Scope,
                    write.Key,
                    new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText(write.Value) },
                    token);
                return true;
            }
            catch (ServerCallException exception) when (exception.StatusCode is FrameStatus.Unavailable or FrameStatus.ResourceExhausted)
            {
                return false;
            }
            catch (SquirixException)
            {
                return false;
            }
        },
        "a write commits",
        cancellationToken);

    private protected static void ConfigureCapacity(TestServiceCollection services)
    {
        services.UseLruCapacity(2);
        _ = services.RemoveAll<TriggerOptions>().AddSingleton(new TriggerOptions { SnapshotEveryNOps = 1, MinGapBetweenSnapshots = TimeSpan.Zero });
    }

    private protected static IntegrationStartOptions Options(string scope, bool bounded = false, bool clean = true, long? budget = null) => new()
    {
        ReplicaCount = 3,
        UsePersistence = true,
        ExtraScope = scope,
        CleanTestDir = clean,
        EvictionBudgetBytes = budget,
        ServicesConfigure = bounded ? ConfigureCapacity : null,
        AutomaticFailoverEnabled = true,
        QuorumReadsEnabled = true,
        ElectionTiming = new TestElectionTiming(),
    };
}
