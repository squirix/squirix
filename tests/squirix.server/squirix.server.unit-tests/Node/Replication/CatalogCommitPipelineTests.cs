using System;
using System.Collections.Concurrent;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Commits catalog records through the existing RF3 commit pipeline and the durable catalog applier.</summary>
public sealed class CatalogCommitPipelineTests
{
    private const string Group = CatalogLogCommand.GroupId;
    private static readonly Guid Cluster = Id(22);
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(10);

    /// <summary>Followers learn a quorum decision while the leader persists it, never before quorum or as a local success on failure.</summary>
    /// <param name="failFlush">Whether to fail the leader's commit metadata write.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task CatalogCommitOverlapsOnlyAfterQuorum(bool failFlush, CancellationToken token)
    {
        using var root = new TempDirectory("catalog-commit-overlap");
        using var hooks = new StallableFollowerLogFaultHooks();
        var genesis = await new CatalogGenesisStore(root).AuthorizeAsync("n1", Manifest(), token);
        await using var leader = await OpenAsync(root, token, hooks);
        await using var follower = await OpenAsync(Path.Join(root, "peer"), token);
        var cache = new StubCache();
        var catalog = new CatalogReplicaState(new CatalogCheckpointStore(root), genesis, leader);
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, Group, "n1") { Catalog = catalog };
        var profile = new ReplicaEntryPolicy(Cluster);
        var factory = new ReplicaMutationFactory(cache, Group, 2, TimeProvider.System, NullLogger.Instance) { EntryPolicy = profile };
        using var tenure = new ReplicaLeaderTenure(2, new ReplicaDriverLease());
        var (pipeline, gateway) = await CreatePipelineAsync(leader, follower, applier, profile, token, tenure);
        try
        {
            await using var coordinator = new ReplicaCommitCoordinator(new ReplicaCommitCoordinatorOptions(3, 0, 0, 2), pipeline, ReplicaFaultHooks.CreateNoOp(), leader.Idempotency)
            {
                BudgetTimeProvider = TimeProvider.System,
                ObserveTimeProvider = TimeProvider.System,
            };
            _ = await tenure.AppendNoopAsync(leader, await leader.GetLeaderTailAsync(token), factory, "n1", token);
            _ = await coordinator.CommitAsync(factory.PrepareLeaderTerm(1), Budget, token);
            _ = await Assert.That(await tenure.IsAuthorizedAsync(coordinator, leader, null, token)).IsTrue();
            var command = new CatalogLogCommand(1, Cluster, 2, 2, CatalogOperation.Genesis, genesis.Digest, null, null);
            gateway.ParkNext("n2");
            hooks.StallNextMetaWrite();
            var commit = coordinator.CommitAsync(factory.PrepareCatalog(command), Budget, token).AsTask();
            await CheckOverlapAsync(gateway, hooks, (leader, coordinator, applier), commit, token);
            if (failFlush)
            {
                hooks.ReleaseWithFailure(new IOException("Injected catalog commit metadata failure."));
                var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(commit, Budget, TimeProvider.System, token);
                _ = await Assert.That(error.Message).StartsWith(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);
                _ = await Assert.That(catalog.Current!.Membership).IsNull();
            }
            else
            {
                hooks.Release();
                _ = await commit.WaitAsync(Budget, TimeProvider.System, token);
                _ = await Assert.That(catalog.Current!.Membership!.Admissions.Length).IsEqualTo(3);
            }
        }
        finally
        {
            gateway.Release();
            hooks.Release();
            _ = await pipeline.CloseAsync();
        }
    }

    /// <summary>A committed current-term no-op preserves durable progress before genesis and the following genesis is quorum replicated.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LeaderCommitsBeforePublishingGenesis(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-commit-pipeline");
        using var leaderDir = new TempDirectory("catalog-commit-leader");
        var a = await new CatalogGenesisStore(leaderDir).AuthorizeAsync("n1", Manifest(), cancellationToken);
        await using var leader = await OpenAsync(leaderDir, cancellationToken);
        await using var follower = await OpenAsync(Path.Join(directory, "follower"), cancellationToken);
        var store = new CatalogCheckpointStore(leaderDir);
        var cache = new StubCache();
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, Group, "n1")
        {
            Catalog = new CatalogReplicaState(store, a, leader),
        };
        var profile = new ReplicaEntryPolicy(Cluster);
        var factory = new ReplicaMutationFactory(cache, Group, 2, TimeProvider.System, NullLogger.Instance) { EntryPolicy = profile };
        var (pipeline, _) = await CreatePipelineAsync(leader, follower, applier, profile, cancellationToken);
        try
        {
            await using var coordinator = new ReplicaCommitCoordinator(
                new ReplicaCommitCoordinatorOptions(3, 0, 0, 2),
                pipeline,
                ReplicaFaultHooks.CreateNoOp(),
                leader.Idempotency)
            {
                BudgetTimeProvider = TimeProvider.System,
                ObserveTimeProvider = TimeProvider.System,
            };
            _ = await coordinator.CommitAsync(factory.PrepareLeaderTerm(1), Budget, cancellationToken);
            var primed = await store.ReadAsync(cancellationToken);
            _ = await Assert.That(primed!.Revision).IsEqualTo(1UL);
            _ = await Assert.That(primed.Membership).IsNull();

            var command = new CatalogLogCommand(1, Cluster, 2, 2, CatalogOperation.Genesis, a.Digest, null, null);
            _ = await coordinator.CommitAsync(factory.PrepareCatalog(command), Budget, cancellationToken);
        }
        finally
        {
            _ = await pipeline.CloseAsync();
        }

        var catalog = await store.ReadAsync(cancellationToken);
        var held = await follower.GetStatusAsync(cancellationToken);
        _ = await Assert.That((catalog!.Revision, held.LastLogIndex, applier.AppliedIndex)).IsEqualTo((2UL, 2UL, 2UL));
        _ = await Assert.That(catalog.Membership!.Admissions.Length).IsEqualTo(3);
        _ = await Assert.That([.. cache.Applied]).IsEmpty();
    }

    /// <summary>A decision delayed at the coordinator's last pre-append boundary cannot consume the next log index.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    public async Task PlacementExpiresBeforeLogging(CancellationToken cancellationToken)
    {
        using var root = new TempDirectory("catalog-expired-placement");
        var clock = new FakeTimeProvider();
        var genesis = Manifest() with
        {
            Version = GenesisManifest.RangeVersion,
            PlacementBudget = new RangePlacementBudget(1, 3, 32, 3, 2, [Host("n1", 1), Host("n2", 2), Host("n3", 3)]),
        };
        var file = await new CatalogGenesisStore(root).AuthorizeAsync("n1", genesis, cancellationToken);
        await using var leader = await OpenAsync(root, cancellationToken);
        await using var follower = await OpenAsync(Path.Join(root, "peer"), cancellationToken);
        var cache = new StubCache();
        var catalog = new CatalogReplicaState(new CatalogCheckpointStore(root, rangeFormat: true), file, leader);
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, Group, "n1") { Catalog = catalog };
        var profile = new ReplicaEntryPolicy(Cluster, true, 3);
        var factory = new ReplicaMutationFactory(cache, Group, 2, clock, NullLogger.Instance) { EntryPolicy = profile };
        using var tenure = new ReplicaLeaderTenure(2, new ReplicaDriverLease());
        var (pipeline, _) = await CreatePipelineAsync(leader, follower, applier, profile, cancellationToken, tenure);
        try
        {
            await using var coordinator = new ReplicaCommitCoordinator(new ReplicaCommitCoordinatorOptions(3, 0, 0, 2), pipeline, new DelayPlacement(clock), leader.Idempotency)
            {
                BudgetTimeProvider = TimeProvider.System,
                ObserveTimeProvider = TimeProvider.System,
            };

            // Write the current term barrier and replicate the identical entry under the fixed clock.
            _ = await tenure.AppendNoopAsync(leader, await leader.GetLeaderTailAsync(cancellationToken), factory, "n1", cancellationToken);
            _ = await coordinator.CommitAsync(factory.PrepareLeaderTerm(1), Budget, cancellationToken);
            _ = await Assert.That(await tenure.IsAuthorizedAsync(coordinator, leader, null, cancellationToken)).IsTrue();
            var proposal = PlacementProposal();
            var mutation = factory.PrepareCatalog(proposal);
            var fence = new RangePlacementFence(tenure, catalog.Current!, clock, clock.GetTimestamp());
            using (pipeline.BindPlacement(mutation, in fence))
            {
                _ = await Assert.That(fence.Current(tenure, catalog.Current)).IsTrue();
                _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(
                    coordinator.CommitAsync(mutation, Budget, CancellationToken.None).AsTask(),
                    Budget,
                    TimeProvider.System,
                    cancellationToken);
            }

            _ = await Assert.That(fence.Current(tenure, catalog.Current)).IsFalse();
            _ = await Assert.That((await leader.GetStatusAsync(cancellationToken)).LastLogIndex).IsEqualTo(1UL);
            _ = await Assert.That((await follower.GetStatusAsync(cancellationToken)).LastLogIndex).IsEqualTo(1UL);
            _ = await Assert.That(pipeline.NextLogIndex).IsEqualTo(2UL);
            var mandatory = MandatoryGenesis(file);
            _ = await coordinator.CommitAsync(factory.PrepareCatalog(mandatory), Budget, cancellationToken);
            _ = await Assert.That(catalog.Current!.Membership!.Admissions.Length).IsEqualTo(3);
        }
        finally
        {
            _ = await pipeline.CloseAsync();
        }
    }

    /// <summary>A volatile quorum index alone does not permit releasing the committed payload.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task CheckpointRequiresDurableCommit(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-volatile-commit");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Manifest(), token);
        await using var log = await OpenAsync(directory, token);
        var first = new CatalogLogCommand(1, Cluster, 1, 2, CatalogOperation.Genesis, genesis.Digest, null, null);
        var payload = CatalogLogCodec.Encode(first);
        var append = new FollowerLogAppendRequest("n1", 2, 0, 0, 0, new[] { new FollowerLogEntry(1, 2, payload) });
        _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitInMemoryAsync(1, 2, token)).Success).IsTrue();
        var store = new CatalogCheckpointStore(directory);
        var replica = new CatalogReplicaState(store, genesis, log);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(replica.ApplyAsync(1, payload, token), Budget, TimeProvider.System, token);
        _ = await Assert.That(await store.ReadAsync(token)).IsNull();
        _ = await Assert.That(await log.AcceptDurableProjectionAsync(1, token)).IsFalse();
        _ = await Assert.That((await log.GetStatusAsync(token)).LastAppliedIndex).IsEqualTo(0UL);
        _ = await Assert.That((await log.GetCommittedEntriesAsync(0, 1, token)).Count).IsEqualTo(1);
    }

    /// <summary>The metadata applier refuses a local command whose index is occupied by different committed bytes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RefusesDifferentCommittedBytes(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-exact-apply");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Manifest(), cancellationToken);
        await using var log = await OpenAsync(directory, cancellationToken);
        var command = new CatalogLogCommand(1, Cluster, 1, 2, CatalogOperation.Genesis, genesis.Digest, null, null);
        var append = new FollowerLogAppendRequest("n1", 2, 0, 0, 0, new[] { new FollowerLogEntry(1, 2, CatalogLogCodec.Encode(command)) });
        _ = await Assert.That((await log.AppendAsync(append, cancellationToken)).Success).IsTrue();
        _ = await log.AdvanceCommitAsync(1, cancellationToken);
        var store = new CatalogCheckpointStore(directory);
        var state = new CatalogReplicaState(store, genesis, log);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(
            state.ApplyAsync(1, CatalogLogCodec.Encode(command with { Term = 1 }), cancellationToken),
            Budget,
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(await store.ReadAsync(cancellationToken)).IsNull();
        _ = await Assert.That((await log.GetStatusAsync(cancellationToken)).LastAppliedIndex).IsEqualTo(0UL);
    }

    private static async Task CheckOverlapAsync(
        FollowerLogRoutingGateway gateway,
        StallableFollowerLogFaultHooks hooks,
        (FollowerLog Log, ReplicaCommitCoordinator Coordinator, ReplicaGroupApplier Applier) leader,
        Task commit,
        CancellationToken token)
    {
        try
        {
            // Only n2 can form a majority with n1. The gateway has no n3 log.
            await gateway.Parked.WaitAsync(Budget, TimeProvider.System, token);
            while (gateway.Heartbeats.Reader.TryRead(out var earlier))
                _ = await Assert.That(earlier.CommitIndex).IsLessThan(2UL);

            _ = await Assert.That(hooks.Entered.IsCompleted).IsFalse();
            gateway.Release();
            await hooks.Entered.WaitAsync(Budget, TimeProvider.System, token);
            using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
            timeout.CancelAfter(Budget);
            while (true)
            {
                var hint = await gateway.Heartbeats.Reader.ReadAsync(timeout.Token);
                if (string.Equals(hint.Node, "n2", StringComparison.Ordinal) && hint.CommitIndex == 2)
                {
                    _ = await Assert.That(hint.PrevLogIndex).IsEqualTo(2UL);
                    break;
                }
            }

            _ = await Assert.That(commit.IsCompleted).IsFalse();
            _ = await Assert.That(leader.Log.Metadata.DurableCommitIndex).IsEqualTo(1UL);
            _ = await Assert.That(leader.Coordinator.CommitIndex).IsEqualTo(1UL);
            _ = await Assert.That(leader.Applier.AppliedIndex).IsEqualTo(1UL);
        }
        catch
        {
            gateway.Release();
            hooks.Release();
            await commit.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            throw;
        }
    }

    private static async Task<(ReplicaGroupCommitPipeline Pipeline, FollowerLogRoutingGateway Gateway)> CreatePipelineAsync(
        FollowerLog leader,
        FollowerLog follower,
        ReplicaGroupApplier applier,
        ReplicaEntryPolicy profile,
        CancellationToken cancellationToken,
        ReplicaLeaderTenure? tenure = null)
    {
        byte[] fingerprint = [1, 2, 3];
        await leader.AdoptTopologyAsync(fingerprint, 1, cancellationToken);
        await follower.AdoptTopologyAsync(fingerprint, 1, cancellationToken);
        var header = new ReplicaRpcHeader(Group, fingerprint, 1, 2, "n1", "n1");
        var gateway = new FollowerLogRoutingGateway(new ConcurrentDictionary<string, FollowerLog>(StringComparer.Ordinal) { ["n2"] = follower });
        var senders = new[]
        {
            new ReplicaFollowerSender(gateway, "n2", in header, 0, 0, Budget) { TimeProvider = TimeProvider.System },
            new ReplicaFollowerSender(gateway, "n3", in header, 0, 0, Budget) { TimeProvider = TimeProvider.System },
        };
        var lagging = new ReplicaLaggingFollowers(Group, new ReplicaEligibility(3), new ReplicaRepairQueue(3), NullLogger.Instance);
        var status = await leader.GetStatusAsync(cancellationToken);
        var pipeline = new ReplicaGroupCommitPipeline(applier, leader, senders, ("n1", 0), lagging, in status, 2) { EntryPolicy = profile, Tenure = tenure };
        return (pipeline, gateway);
    }

    private static RangePlacementBudgetHost Host(string node, int incarnation) => new(
        node,
        Id(incarnation),
        node,
        node,
        true,
        32,
        16,
        new RangePlacementResources(100, 100, 100, 100, 100),
        default,
        new RangePlacementResources(1, 1, 1, 1, 1));

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static CatalogLogCommand MandatoryGenesis(CatalogGenesisFile file) => new(
        CatalogLogCommand.RangeVersion,
        Cluster,
        2,
        2,
        CatalogOperation.Genesis,
        file.Digest,
        null,
        null);

    private static GenesisManifest Manifest() => new(1, Cluster, [Node("n1", 1), Node("n2", 2), Node("n3", 3)]);

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6000"),
        new Uri($"rediss://{name}.example:7200"));

    private static async Task<FollowerLog> OpenAsync(string directory, CancellationToken cancellationToken, IFollowerLogFaultHooks? hooks = null)
    {
        var options = new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System, FaultHooks = hooks };
        var log = new FollowerLog(directory, Group, GroupComposition.Create(Group), NullLogger<FollowerLog>.Instance, options);
        try
        {
            await log.OpenSeededAsync(cancellationToken);
            return log;
        }
        catch
        {
            await log.DisposeAsync();
            throw;
        }
    }

    private static CatalogLogCommand PlacementProposal()
    {
        var intent = new RangePlacementIntent(Id(16), 1, 1, RangePlacementKind.Leader, Id(17), Guid.Empty, "n2", 0, Guid.Empty, "n1", 9000, 9000, 5500, 0, 0, 120, 2);
        return new CatalogLogCommand(
            CatalogLogCommand.RangeVersion,
            Cluster,
            2,
            2,
            CatalogOperation.PlacementIntent,
            null,
            null,
            null,
            Intent: new RangePlacementIntentCommand(1, intent));
    }

    private sealed class DelayPlacement : IReplicaCommitFaultHooks
    {
        private readonly FakeTimeProvider _clock;

        internal DelayPlacement(FakeTimeProvider clock)
        {
            _clock = clock;
        }

        public ValueTask OnStageAsync(ReplicaCommitStage stage, PreparedReplicaMutation mutation, CancellationToken cancellationToken)
        {
            if (stage == ReplicaCommitStage.Prepared && mutation.LogIndex == 2)
                _clock.Advance(RangeSamplingPolicy.MaximumAge + TimeSpan.FromTicks(1));
            return ValueTask.CompletedTask;
        }
    }
}
