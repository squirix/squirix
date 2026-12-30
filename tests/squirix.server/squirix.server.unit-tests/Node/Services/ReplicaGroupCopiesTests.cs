using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Verifies the status source reports the leader's view of the other copies of its group.</summary>
[Immutable]
public sealed class ReplicaGroupCopiesTests : ServerUnitTestBase
{
    /// <summary>The entries in the leader's log, all committed, when the unverified copy is listed.</summary>
    private const ulong LogLength = 5UL;

    /// <summary>Verifies a follower lists no copies, and a leader lists them only once its coordinator runs.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FollowerListsNoCopies(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-copies-follower");
        await using var registry = CreateRegistry(dir, CreateTopology(3));
        await registry.OpenAsync(cancellationToken);
        var idempotency = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        await using var coordinator = new ReplicaCommitCoordinator(
            new ReplicaCommitCoordinatorOptions(3, 0, 0, 2),
            new FirstFollowerPipeline(),
            ReplicaFaultHooks.CreateNoOp(),
            idempotency)
        {
            ObserveTimeProvider = TimeProvider.System,
            BudgetTimeProvider = TimeProvider.System,
        };
        ReplicaCommitCoordinator? running = null;
        var source = new ReplicaGroupStatusSource(registry, CreateTopology(3, true), new MtlsOptions(), new ThreeNodeGroupLocator(), _ => running, "node-a");
        var state = registry.StateFor("node-a");
        state.SetElectionDriven(true);
        state.ObserveHigherTerm(4UL);
        running = coordinator;
        var following = (await source.GetSnapshotsAsync(cancellationToken))[0];
        _ = state.BecomeLeader(4UL);
        running = null;
        var starting = (await source.GetSnapshotsAsync(cancellationToken))[0];
        running = coordinator;
        var elected = (await source.GetSnapshotsAsync(cancellationToken))[0];
        _ = state.GrantAuthority(4UL);
        var leading = (await source.GetSnapshotsAsync(cancellationToken))[0];

        _ = await Assert.That((following.ReportsCopies, following.Peers.Count, following.HasAuthority, following.WriteQuorumAvailable)).IsEqualTo((false, 0, false, false));
        _ = await Assert.That((starting.ReportsCopies, starting.Peers.Count)).IsEqualTo((false, 0));
        _ = await Assert.That((elected.Peers.Count, elected.HasAuthority)).IsEqualTo((2, false));
        _ = await Assert.That((leading.Peers.Count, leading.HasAuthority)).IsEqualTo((2, true));
    }

    /// <summary>Leadership observations require both voter sets until finalization, then only the retained voters.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ReadinessTracksReplacementVoters(CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-copies-replacement");
        await SeededLogs.SeedGroupsAsync(dir, ["node-a"], token);
        var topology = CreateTopology(3);
        await using var registry = CreateRegistry(dir, topology);
        await registry.OpenAsync(token);
        var progress = new ReplicaProgress(1, 0, 0, 0, registry.TopologyFingerprint, topology.ConfigurationGeneration);
        var joint = new ReplicaVotingConfiguration(4, 0b0111, 0b1011);
        var record = new ReplicaVotingRecord(1, 1, ["node-a", "node-b", "node-c", "node-d"], in joint);
        var changing = registry.ConfigureEligibility("node-a", record);
        foreach (var slot in new[] { 0, 1, 3 })
            _ = await Assert.That(changing.TryMarkReady(slot, in progress)).IsTrue();
        _ = await Assert.That(changing.AllCanCountInWriteQuorum()).IsFalse();
        _ = await Assert.That(changing.TryMarkReady(2, in progress)).IsTrue();
        _ = await Assert.That(changing.AllCanCountInWriteQuorum()).IsTrue();

        var stable = new ReplicaVotingConfiguration(4, joint.NewVoters, joint.NewVoters);
        var replacement = new ReplicaVotingRecord(2, 1, record.Members, in stable);
        var final = registry.ConfigureEligibility("node-a", replacement);
        _ = await Assert.That(final.TryMarkReady(0, in progress)).IsTrue();
        _ = await Assert.That(final.TryMarkReady(1, in progress)).IsTrue();
        _ = await Assert.That(final.HasWriteMajority(stable)).IsTrue();
        _ = await Assert.That(final.AllCanCountInWriteQuorum()).IsFalse();
        _ = await Assert.That(final.TryMarkReady(3, in progress)).IsTrue();
        _ = await Assert.That(final.CanCountInWriteQuorum(2)).IsFalse();
        _ = await Assert.That(registry.EligibilityFor("node-a").AllCanCountInWriteQuorum()).IsTrue();

        await using var coordinator = new ReplicaCommitCoordinator(
            new ReplicaCommitCoordinatorOptions(4, 0, 0, 2) { Voting = stable },
            new FirstFollowerPipeline(),
            ReplicaFaultHooks.CreateNoOp(),
            new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System),
            final)
        {
            ObserveTimeProvider = TimeProvider.System,
            BudgetTimeProvider = TimeProvider.System,
            VotingRecord = replacement,
        };
        var source = new ReplicaGroupStatusSource(registry, topology, new MtlsOptions(), new ThreeNodeGroupLocator(), _ => coordinator, "node-a");
        var snapshot = (await source.GetSnapshotsAsync(token))[0];
        _ = await Assert.That(snapshot.ReplicaCount).IsEqualTo(3);
        await SequenceAssert.EqualAsync([new ReplicaPeerStatus("node-b", "ready", 0), new ReplicaPeerStatus("node-d", "ready", 0)], snapshot.Peers);
    }

    /// <summary>A former leader reports the durable voter count even with a spare slot in its local table.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task DemotedLeaderReportsDurableVoters(CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-copies-demoted");
        await SeededLogs.SeedGroupsAsync(dir, ["node-a"], token);
        await using var registry = CreateRegistry(dir, CreateTopology(3));
        await registry.OpenAsync(token);
        _ = await Assert.That(registry.TryGetLog("node-a", out var log)).IsTrue();
        var state = registry.StateFor("node-a");
        state.SetElectionDriven(true);
        state.ObserveHigherTerm(2UL);
        _ = state.BecomeLeader(2UL);
        _ = state.GrantAuthority(2UL);
        var source = new ReplicaGroupStatusSource(registry, CreateTopology(3, true), new MtlsOptions(), new ThreeNodeGroupLocator(), static _ => null, "node-a");
        ReplicaVotingRecord[] records =
        [
            new(1, 2, ["node-a", "node-b", "node-c"], ReplicaVotingConfiguration.Stable(3)),
            new(2, 2, ["node-a", "node-b", "node-c", "node-d"], new ReplicaVotingConfiguration(4, 7, 11)),
            new(3, 2, ["node-a", "node-b", "node-c", "node-d"], new ReplicaVotingConfiguration(4, 11, 11)),
        ];
        foreach (var record in records)
        {
            var entry = new FollowerLogEntry(record.Index, 2, ReplicaVotingRecordCodec.Encode(record));
            var request = new FollowerLogAppendRequest("node-a", 2, record.Index - 1, record.Index == 1 ? 0UL : 2UL, record.Index - 1, new[] { entry });
            _ = await Assert.That((await log!.AppendAsync(request, token)).Success).IsTrue();
            _ = await Assert.That((await log.AdvanceCommitAsync(record.Index, token)).Success).IsTrue();
            _ = registry.ConfigureEligibility("node-a", record);
        }

        state.ObserveHigherTerm(3UL);
        var follower = (await source.GetSnapshotsAsync(token))[0];
        _ = await Assert.That((follower.IsLeader, follower.ReportsCopies, follower.ReplicaCount)).IsEqualTo((false, false, 3));
    }

    /// <summary>Reports the in-flight union and both ready majorities even while the catalog still names the old voters.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task JointLeaderReportsItsDurableReplicaTable(CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-copies-joint");
        await SeededLogs.SeedGroupsAsync(dir, ["node-a"], token);
        var topology = CreateTopology(3);
        await using var registry = CreateRegistry(dir, topology);
        await registry.OpenAsync(token);
        var voting = new ReplicaVotingConfiguration(4, 0b0111, 0b1011);
        var record = new ReplicaVotingRecord(1, 1, ["node-a", "node-b", "node-c", "node-d"], in voting);
        var eligibility = registry.ConfigureEligibility("node-a", record);
        var progress = new ReplicaProgress(1, 0, 0, 0, registry.TopologyFingerprint, topology.ConfigurationGeneration);
        _ = eligibility.TryMarkReady(0, in progress);
        _ = eligibility.TryMarkReady(1, in progress);
        var idempotency = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        await using var coordinator = new ReplicaCommitCoordinator(
            new ReplicaCommitCoordinatorOptions(4, 0, 0, 2) { Voting = voting },
            new FirstFollowerPipeline(),
            ReplicaFaultHooks.CreateNoOp(),
            idempotency,
            eligibility)
        {
            ObserveTimeProvider = TimeProvider.System,
            BudgetTimeProvider = TimeProvider.System,
            VotingRecord = record,
        };
        var source = new ReplicaGroupStatusSource(registry, topology, new MtlsOptions(), new ThreeNodeGroupLocator(), _ => coordinator, "node-a");

        var snapshot = (await source.GetSnapshotsAsync(token))[0];

        await SequenceAssert.EqualAsync(
            [new ReplicaPeerStatus("node-b", "ready", 0), new ReplicaPeerStatus("node-c", "recovering", 0), new ReplicaPeerStatus("node-d", "recovering", 0)],
            snapshot.Peers);
        _ = await Assert.That(snapshot.WriteQuorumAvailable).IsTrue();
    }

    /// <summary>
    /// Verifies the leader reads each other copy's lag from the acknowledgements of the running coordinator, so a follower that acknowledged the
    /// writes is not behind, and that its quorum follows the copies that count.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LeaderListsCopiesWithLag(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-copies-lag");
        await SeededLogs.SeedGroupsAsync(dir, ["node-a"], cancellationToken);
        await using var registry = CreateRegistry(dir, CreateTopology(3));
        await registry.OpenAsync(cancellationToken);
        _ = registry.TryGetLog("node-a", out var log);
        var entry = new FollowerLogEntry(1, 1, ReadOnlyMemory<byte>.Of(1, 2, 3));
        _ = await log!.AppendAsync(new FollowerLogAppendRequest("node-a", 1, 0, 0, 0, ReadOnlyMemory<FollowerLogEntry>.Of(entry)), cancellationToken);
        var eligibility = registry.EligibilityFor("node-a");
        var idempotency = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);

        // Node-b acknowledges the entry at once; node-c is held back, so the commit completes on the majority of the leader and node-b.
        var pipeline = new FirstFollowerPipeline();
        await using var coordinator = new ReplicaCommitCoordinator(
            new ReplicaCommitCoordinatorOptions(3, 0, 0, 2),
            pipeline,
            ReplicaFaultHooks.CreateNoOp(),
            idempotency,
            eligibility)
        {
            ObserveTimeProvider = TimeProvider.System,
            BudgetTimeProvider = TimeProvider.System,
        };
        var source = new ReplicaGroupStatusSource(registry, CreateTopology(3), new MtlsOptions(), new ThreeNodeGroupLocator(), _ => coordinator, "node-a");
        var before = (await source.GetSnapshotsAsync(cancellationToken))[0];

        _ = await coordinator.CommitAsync(Mutation(), TimeSpan.FromSeconds(5), cancellationToken);
        var committed = (await source.GetSnapshotsAsync(cancellationToken))[0];
        eligibility.Forget(2);
        var mixed = (await source.GetSnapshotsAsync(cancellationToken))[0];
        eligibility.Forget(1);
        var lost = (await source.GetSnapshotsAsync(cancellationToken))[0];
        pipeline.Release();

        _ = await Assert.That((committed.ReportsCopies, committed.HasAuthority, committed.WriteQuorumAvailable)).IsEqualTo((true, true, true));
        await SequenceAssert.EqualAsync([new ReplicaPeerStatus("node-b", "ready", 1), new ReplicaPeerStatus("node-c", "ready", 1)], before.Peers);
        await SequenceAssert.EqualAsync([new ReplicaPeerStatus("node-b", "ready", 0), new ReplicaPeerStatus("node-c", "ready", 1)], committed.Peers);
        await SequenceAssert.EqualAsync([new ReplicaPeerStatus("node-b", "ready", 0), new ReplicaPeerStatus("node-c", "catching-up", 1)], mixed.Peers);
        _ = await Assert.That(mixed.WriteQuorumAvailable).IsTrue();
        _ = await Assert.That(lost.WriteQuorumAvailable).IsFalse();
    }

    /// <summary>Verifies a copy that is not ready counts its lag from its verified report, not from the commit index the coordinator started at.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UnverifiedCopyLagsByWholeLog(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-copies-unverified");
        await SeededLogs.SeedGroupsAsync(dir, ["node-a"], cancellationToken);
        await using var registry = CreateRegistry(dir, CreateTopology(3));
        await registry.OpenAsync(cancellationToken);
        _ = registry.TryGetLog("node-a", out var log);
        var entries = new FollowerLogEntry[LogLength];
        for (var index = 1UL; index <= LogLength; index++)
            entries[index - 1] = new FollowerLogEntry(index, 1, ReadOnlyMemory<byte>.Of(1, 2, 3));
        _ = await log!.AppendAsync(new FollowerLogAppendRequest("node-a", 1, 0, 0, 0, ReadOnlyMemory<FollowerLogEntry>.Of(entries)), cancellationToken);
        var eligibility = registry.EligibilityFor("node-a");
        eligibility.Forget(2);
        var idempotency = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        await using var coordinator = new ReplicaCommitCoordinator(
            new ReplicaCommitCoordinatorOptions(3, LogLength, LogLength, 2),
            new FirstFollowerPipeline(),
            ReplicaFaultHooks.CreateNoOp(),
            idempotency,
            eligibility)
        {
            ObserveTimeProvider = TimeProvider.System,
            BudgetTimeProvider = TimeProvider.System,
        };
        var source = new ReplicaGroupStatusSource(registry, CreateTopology(3), new MtlsOptions(), new ThreeNodeGroupLocator(), _ => coordinator, "node-a");

        var snapshot = (await source.GetSnapshotsAsync(cancellationToken))[0];

        await SequenceAssert.EqualAsync([new ReplicaPeerStatus("node-b", "ready", 0), new ReplicaPeerStatus("node-c", "catching-up", LogLength)], snapshot.Peers);
    }

    private static ReplicaGroupRegistry CreateRegistry(string dir, TopologyOptions topology)
    {
        byte[] fingerprint = [.. TopologyFingerprint.CreateFromTopology(topology, new MtlsOptions()).Bytes];
        return new ReplicaGroupRegistry(
            dir,
            ["node-a"],
            topology.ReplicaCount,
            fingerprint,
            topology.ConfigurationGeneration,
            NullLoggerFactory.Instance,
            new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            ElectionClock = TimeProvider.System,
        };
    }

    private static TopologyOptions CreateTopology(int replicaCount, bool automaticFailover = false) =>
        new([new ServerPeer { NodeId = "node-a", Uri = new Uri("https://localhost:6131") }])
        {
            ClusterId = "copies-c",
            NodeId = "node-a",
            Uri = new Uri("https://localhost:6131"),
            ReplicaCount = replicaCount,
            AutomaticFailoverEnabled = automaticFailover,
        };

    private static PreparedReplicaMutation Mutation() => new(
        new ReplicaOperationIdentity("node-a", "client", "123456789abcdef0123456789abcdef0", new byte[] { 1 }),
        1,
        1,
        new ReplicaMutationPayload(new byte[] { 2 }, new byte[] { 3 }, 1));

    /// <summary>Commit pipeline whose second slot acknowledges every entry at once and whose other followers answer only once released.</summary>
    private sealed class FirstFollowerPipeline : IReplicaCommitPipeline
    {
        private readonly TaskCompletionSource _released = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ValueTask AdvanceCommitIndexAsync(ulong commitIndex, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public async ValueTask<ReplicaDurableAcknowledgement> AppendFollowerAsync(int replicaIndex, PreparedReplicaMutation mutation, CancellationToken cancellationToken)
        {
            if (replicaIndex != 1)
                await _released.Task.ConfigureAwait(false);

            return new ReplicaDurableAcknowledgement(mutation.GroupId, mutation.Term, mutation.LogIndex, mutation.OperationFingerprint, mutation.PayloadChecksum, true, true);
        }

        public ValueTask AppendLocalAsync(OneOrMany<PreparedReplicaMutation> mutations, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask ApplyMemoryAsync(PreparedReplicaMutation mutation, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public void RecordLaggingReplica(int replicaIndex, ulong logIndex)
        {
        }

        internal void Release() => _ = _released.TrySetResult();
    }
}
