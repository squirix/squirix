using System;
using System.Collections.Concurrent;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Replication;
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
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Commits catalog records through the existing RF3 commit pipeline and the durable catalog applier.</summary>
public sealed class CatalogCommitPipelineTests
{
    private const string Group = CatalogLogCommand.GroupId;
    private static readonly Guid Cluster = Id(22);
    private static readonly TimeSpan Budget = TimeSpan.FromSeconds(10);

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
        var pipeline = await CreatePipelineAsync(leader, follower, applier, profile, cancellationToken);
        try
        {
            await using var coordinator = new ReplicaCommitCoordinator(new ReplicaCommitCoordinatorOptions(3, 0, 0, 2), pipeline, ReplicaFaultHooks.CreateNoOp(), leader.Idempotency)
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
        _ = await Assert.That(cache.Applied.ToArray()).IsEmpty();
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
            state.ApplyAsync(1, CatalogLogCodec.Encode(command with { Term = 1 }), cancellationToken), Budget, TimeProvider.System, cancellationToken);
        _ = await Assert.That(await store.ReadAsync(cancellationToken)).IsNull();
        _ = await Assert.That((await log.GetStatusAsync(cancellationToken)).LastAppliedIndex).IsEqualTo(0UL);
    }

    private static async Task<ReplicaGroupCommitPipeline> CreatePipelineAsync(
        FollowerLog leader, FollowerLog follower, ReplicaGroupApplier applier, ReplicaEntryPolicy profile, CancellationToken cancellationToken)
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
        return new ReplicaGroupCommitPipeline(applier, leader, senders, ("n1", 0), lagging, in status, 2) { EntryPolicy = profile };
    }

    private static async Task<FollowerLog> OpenAsync(string directory, CancellationToken cancellationToken)
    {
        var log = new FollowerLog(directory, Group, GroupComposition.Create(Group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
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

    private static GenesisManifest Manifest() => new(1, Cluster, [Node("n1", 1), Node("n2", 2), Node("n3", 3)]);

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6000"),
        new Uri($"rediss://{name}.example:7200"));

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
