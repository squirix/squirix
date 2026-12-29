using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>The initial range map requires a committed catalog authorization and a proven current-term data commit.</summary>
public sealed partial class CatalogGroupBootstrapTests
{
    private static readonly Guid Cluster = Id(30);
    private static readonly GenesisManifest Manifest = RangeHostingManifest.Create(Cluster, [Node("n1", 1), Node("n2", 2), Node("n3", 3)], 1);
    private static readonly HandoffLogPosition Barrier = new(29, 4);

    private static readonly string Digest = new('a', 64);
    private static readonly CatalogGroupPlan Group = RangeGroupAdmission.Initial(Manifest)[0];

    private static readonly GenesisManifest Pair = Manifest with { InitialGroups = 2 };
    private static readonly CatalogGroupPlan Target = RangeGroupAdmission.Initial(Pair)[1];
    private static readonly RangeRoute Neighbor = RangeInitialPlacement.Route(RangeGroupAllocation.InitialRangeId(Cluster, 1), Target.GroupId, 1, 2);

    private static readonly RangeRoute Parent = RangeInitialPlacement.Route(RangeGroupAllocation.InitialRangeId(Cluster, 0), Group.GroupId, 0, 2);
    private static readonly HandoffLogPosition Ready = new(33, 7);

    /// <summary>Only the committed promotion changes effective voters, preserving the founding plan and serving range epoch.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LearnerPromotionReplaysExactly(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-learner-assignment");
        var genesis = await CreateGenesisAsync(directory, token);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        var learner = new CatalogLearnerPlan(Id(64), Group.GroupId, "n4", "n3");
        var admission = CatalogJoinRequest.ForRange(Cluster, Id(63), Node("n4", 4), 3);
        var verified = new CatalogLearnerProof(Group.GroupId, learner.OperationId, 2, 11);
        var promoted = new CatalogLearnerPromotion(Group.GroupId, learner.OperationId, 13, 3);
        await using (var catalog = Open(directory, CatalogLogCommand.GroupId))
        {
            await catalog.OpenSeededAsync(token);
            await AppendCatalogAsync(catalog, Command(1, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest }, token);
            await AppendCatalogAsync(catalog, Command(2, CatalogOperation.DeclareGroup) with { Plan = Group }, token);
            _ = await catalog.AdvanceCommitAsync(2, token);
            _ = await store.ReplayCommittedAsync(catalog, genesis, token);
            var proof = await GetProofAsync(store, directory, token);
            await AppendCatalogAsync(catalog, Command(3, CatalogOperation.GroupReady) with { Proof = proof }, token);
            await AppendCatalogAsync(catalog, BootstrapLog.Initial(4), token);
            await AppendCatalogAsync(catalog, Command(5, CatalogOperation.AssignLearner) with { Learner = learner }, token);
            await AppendCatalogAsync(catalog, Command(6, CatalogOperation.Admit) with { Join = admission, AuthenticatedNode = "n4" }, token);
            var host = Manifest.PlacementBudget!.Hosts[0] with
            {
                NodeId = "n4",
                Incarnation = Id(4),
                Host = "n4",
                Domain = "n4",
                Foreground = new RangeForegroundBudget(100, 0, 100, 10),
            };
            await BootstrapLog.AppendRangeAsync(catalog, 7, new RangeCatalogCommand(RangeCatalogAction.EnrollHost, 6, Host: host), token);
            await AppendCatalogAsync(catalog, Command(8, CatalogOperation.AssignLearner) with { Learner = learner }, token);
            _ = await catalog.AdvanceCommitAsync(7, token);
            var beforeCommit = await store.ReplayCommittedAsync(catalog, genesis, token);
            _ = await Assert.That(beforeCommit!.Ranges!.Metadata.Budget!.Hosts.Length).IsEqualTo(4);
            _ = await Assert.That(beforeCommit.Groups!.Placements[0].Learner).IsNull();

            await AppendCatalogAsync(catalog, Command(9, CatalogOperation.AssignLearner) with { Learner = learner with { ReplacedNodeId = "n2" } }, token);
            await AppendCatalogAsync(catalog, Command(10, CatalogOperation.LearnerReady) with { LearnerProof = verified with { OperationId = Id(67) } }, token);
            await AppendCatalogAsync(catalog, Command(11, CatalogOperation.LearnerReady) with { LearnerProof = verified }, token);
            _ = await catalog.AdvanceCommitAsync(10, token);
            var pending = await store.ReplayCommittedAsync(catalog, genesis, token);
            _ = await Assert.That(pending!.Groups!.Placements[0].Learner?.Plan).IsEqualTo(learner);
            _ = await Assert.That(pending.Groups.Placements[0].Learner!.Proof).IsNull();
            await CommitPromotionAsync(catalog, store, genesis, promoted, token);
        }

        await BootstrapLog.VerifyPromotionAsync(directory, genesis, (learner, verified, promoted), token);
    }

    /// <summary>Only final publication changes the geometry. Partial progress survives a cold restart.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RangeMovesOnlyAfterFinalActivation(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-range-activation");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Pair, token);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        var upper = BootstrapLog.Boundary();
        var first = BootstrapLog.Move(70) with { Through = upper };
        var last = BootstrapLog.Move(72) with { After = upper };
        await BootstrapLog.ActivatePrefixAsync(directory, genesis, store, first, last, token);

        await using (var resumed = Open(directory, CatalogLogCommand.GroupId))
        {
            await resumed.OpenAsync(token);
            await BootstrapLog.AppendRangeAsync(resumed, 13, new RangeCatalogCommand(RangeCatalogAction.Publish, 12, first, Decision: 10, Applied: new HandoffLogPosition(34, 7)), token);
            await BootstrapLog.AppendRangeAsync(resumed, 14, new RangeCatalogCommand(RangeCatalogAction.Release, 13, first, Decision: 10, Cleanup: new HandoffLogPosition(30, 4)), token);
            await BootstrapLog.AppendRangeAsync(resumed, 15, new RangeCatalogCommand(RangeCatalogAction.Reserve, 14, last with { After = null }), token);
            _ = await resumed.AdvanceCommitAsync(15, token);
            var prefix = (await store.ReplayCommittedAsync(resumed, genesis, token))!;
            await CheckDecisionAsync(prefix, first, 7, 10, 13, 14);
            _ = await Assert.That(prefix.Ranges!.Metadata.Overlays[0]).IsEqualTo(RangeBatchLedger.Overlay(prefix.Ranges.Metadata.Decisions[0]));
            _ = await Assert.That(prefix.Ranges.Revision).IsEqualTo(6UL);
            await BootstrapLog.AppendRangeAsync(resumed, 16, new RangeCatalogCommand(RangeCatalogAction.Reserve, 15, last), token);
            await BootstrapLog.AppendRangeAsync(resumed, 17, new RangeCatalogCommand(RangeCatalogAction.Commit, 16, last, new HandoffLogPosition(31, 5), new HandoffLogPosition(38, 8), Digest), token);
            await BootstrapLog.AppendRangeAsync(resumed, 18, new RangeCatalogCommand(RangeCatalogAction.Publish, 17, last, Decision: 17, Applied: new HandoffLogPosition(39, 8)), token);
            await BootstrapLog.AppendRangeAsync(resumed, 19, new RangeCatalogCommand(RangeCatalogAction.Release, 18, last, Decision: 17, Cleanup: new HandoffLogPosition(32, 5)), token);
            _ = await resumed.AdvanceCommitAsync(19, token);
            var completed = (await store.ReplayCommittedAsync(resumed, genesis, token))!;
            _ = await Assert.That(completed.Ranges!.Metadata.Overlays.IsEmpty).IsTrue();
            _ = await Assert.That(completed.Ranges.Metadata.Decisions[1].Released).IsEqualTo(19UL);
            _ = await Assert.That(completed.Ranges.Routes[0]).IsEqualTo(last.Successors[0]);
            _ = await Assert.That(completed.Ranges.Routes[1]).IsEqualTo(Neighbor);
        }

        await using var reopened = Open(directory, CatalogLogCommand.GroupId);
        await reopened.OpenAsync(token);
        await AppendCatalogAsync(reopened, Command(20, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest }, token);
        await AppendCatalogAsync(reopened, Command(21, CatalogOperation.DeclareGroup) with { Plan = Group }, token);
        await AppendCatalogAsync(reopened, BootstrapLog.Initial(22, true), token);
        _ = await reopened.AdvanceCommitAsync(22, token);
        var restored = (await new CatalogCheckpointStore(directory, rangeFormat: true).ReplayCommittedAsync(reopened, genesis, token))!;
        _ = await Assert.That(restored.Revision).IsEqualTo(22UL);
        _ = await Assert.That(restored.Ranges!.Revision).IsEqualTo(18UL);
        _ = await Assert.That(restored.Ranges.Routes[0]).IsEqualTo(last.Successors[0]);
        _ = await Assert.That(restored.Ranges.Routes[1]).IsEqualTo(Neighbor);
        _ = await Assert.That(restored.Groups!.FindPlacement(Group.GroupId)!.DeclaringRevision).IsEqualTo(2UL);
    }

    /// <summary>Another ready founder may advance while the first is waiting, but publication needs both committed proofs.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ReadyFounderCanPassWaitingFounder(CancellationToken token)
    {
        var plans = RangeGroupAdmission.Initial(Pair);
        var members = CatalogMembership.Bootstrap(Pair, 1);
        var groups = new CatalogGroupDirectory([], members, 1).Declare(plans[0], members, 2).Declare(plans[1], members, 3);
        var current = new CatalogCheckpoint(Cluster, 3, members) { Groups = groups };
        var genesis = Command(0, CatalogOperation.Genesis) with { GenesisDigest = Digest };
        var second = new CatalogGroupProof(plans[1].GroupId, plans[1].OperationId, 2, 2, 1);
        var command = await CatalogBootstrapService.NextPlacementAsync(genesis, current, plans, ObserveSecondAsync, token);
        _ = await Assert.That(command!.Operation).IsEqualTo(CatalogOperation.GroupReady);
        _ = await Assert.That(command.Proof).IsEqualTo(second);
        var partial = current with { Revision = 4, Groups = groups.MarkReady(second, members, 4) };
        _ = await Assert.That(CatalogBootstrapService.BootstrapAdvanced(current, partial, command)).IsTrue();
        _ = await Assert.That(CatalogBootstrapService.BootstrapAdvanced(current, current with { Revision = 4 }, command)).IsFalse();
        _ = await Assert.That(CatalogBootstrapService.BootstrapAdvanced(partial, partial with { Revision = 5 }, command)).IsFalse();
        var blocked = await CatalogBootstrapService.NextPlacementAsync(genesis, partial, plans, ObserveSecondAsync, token);
        _ = await Assert.That(blocked).IsNull();

        var first = new CatalogGroupProof(plans[0].GroupId, plans[0].OperationId, 3, 4, 1);
        var ready = partial with { Revision = 5, Groups = partial.Groups.MarkReady(first, members, 5) };
        var publish = await CatalogBootstrapService.NextPlacementAsync(genesis, ready, plans, ObserveSecondAsync, token);
        _ = await Assert.That(publish!.Range!.Action).IsEqualTo(RangeCatalogAction.Initial);
        _ = await Assert.That(publish.Range.Owners.AsSpan().SequenceEqual([plans[0].GroupId, plans[1].GroupId])).IsTrue();
        return;

        Task<CatalogGroupProof?> ObserveSecondAsync(CatalogGroupPlan plan, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(plan.GroupId == second.GroupId ? second : null);
        }
    }

    /// <summary>Each data group has its own member width regardless of the metadata voter count.</summary>
    [Test]
    public async Task ResolvesGroupsWithDifferentWidths()
    {
        var manifest = Manifest;
        var genesis = CatalogMembership.Bootstrap(manifest, 1);
        var fourth = CatalogJoinRequest.ForRange(Cluster, Id(7), Node("n4", 4), 3);
        var fifth = CatalogJoinRequest.ForRange(Cluster, Id(8), Node("n5", 5), 3);
        var joined = genesis.ApplyAdmission(fourth, "n4", 2).Membership.ApplyAdmission(fifth, "n5", 3).Membership;
        var wide = new CatalogGroupPlan(Id(65), Id(66), "n5", ["n1", "n2", "n3", "n4", "n5"]);
        var directory = new CatalogGroupDirectory([], joined, 3).Declare(Group, joined, 4).Declare(wide, joined, 5);
        var checkpoint = new CatalogCheckpoint(Cluster, 5, joined) { Groups = directory };
        IReplicaGroupLocator locator = new CatalogReplicaLocator(manifest, () => checkpoint);

        _ = await Assert.That(locator.GetReplicaMembers(CatalogLogCommand.GroupId).AsSpan().SequenceEqual(Group.Voters.AsSpan())).IsTrue();
        _ = await Assert.That(locator.GetReplicaMembers(Group.StorageId).AsSpan().SequenceEqual(Group.Voters.AsSpan())).IsTrue();
        _ = await Assert.That(locator.GetReplicaMembers(wide.StorageId).AsSpan().SequenceEqual(wide.Voters.AsSpan())).IsTrue();
    }

    /// <summary>A committed retry cannot change a group's initial voters, and a foreign proof cannot enable it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReusesStablePlanAndRejectsForeignProof(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-group-retry");
        var genesis = await CreateGenesisAsync(directory, cancellationToken);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        await using var catalog = Open(directory, CatalogLogCommand.GroupId);
        await catalog.OpenSeededAsync(cancellationToken);
        await AppendCatalogAsync(catalog, Command(1, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest }, cancellationToken);
        await AppendCatalogAsync(catalog, Command(2, CatalogOperation.DeclareGroup) with { Plan = Group }, cancellationToken);
        await AppendCatalogAsync(catalog, Command(3, CatalogOperation.DeclareGroup) with { Plan = Group with { PreferredLeader = "n2" } }, cancellationToken);
        await AppendCatalogAsync(catalog, Command(4, CatalogOperation.DeclareGroup) with { Plan = Group with { GroupId = Id(43) } }, cancellationToken);
        var wrongPlacement = new CatalogGroupProof(Group.GroupId, Id(50), 2, 2, 1);
        await AppendCatalogAsync(catalog, Command(5, CatalogOperation.GroupReady) with { Proof = wrongPlacement }, cancellationToken);
        await AppendCatalogAsync(catalog, BootstrapLog.Initial(6), cancellationToken);
        _ = await catalog.AdvanceCommitAsync(6, cancellationToken);

        var replayed = await store.ReplayCommittedAsync(catalog, genesis, cancellationToken);
        _ = await Assert.That(replayed!.Revision).IsEqualTo(6UL);
        _ = await Assert.That(replayed.Groups!.Placements.Length).IsEqualTo(1);
        _ = await Assert.That(replayed.Groups.Placements[0].Plan.PreferredLeader).IsEqualTo("n1");
        _ = await Assert.That(replayed.Groups.Placements[0].Proof).IsNull();
        _ = await Assert.That(replayed.Ranges!.Routes.IsEmpty).IsTrue();
    }

    /// <summary>Checks that stale abort cannot clear new attempt.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task StaleAbortCannotClearNewAttempt(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-range-abort");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Pair, token);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        await using var log = Open(directory, CatalogLogCommand.GroupId);
        await BootstrapLog.PrepareServingMapAsync(log, genesis, token);
        var first = BootstrapLog.Move(70);
        var second = BootstrapLog.Move(72);
        await BootstrapLog.AppendRangeAsync(log, 7, new RangeCatalogCommand(RangeCatalogAction.Reserve, 6, first), token);
        await BootstrapLog.AppendRangeAsync(log, 8, new RangeCatalogCommand(RangeCatalogAction.Reserve, 7, second), token);
        await BootstrapLog.AppendRangeAsync(log, 9, new RangeCatalogCommand(RangeCatalogAction.Abort, 8, first), token);
        await BootstrapLog.AppendRangeAsync(log, 10, new RangeCatalogCommand(RangeCatalogAction.Commit, 9, first, Barrier, Ready, Digest), token);
        await BootstrapLog.AppendRangeAsync(log, 11, new RangeCatalogCommand(RangeCatalogAction.Reserve, 10, second), token);
        _ = await log.AdvanceCommitAsync(11, token);
        var aborted = (await store.ReplayCommittedAsync(log, genesis, token))!.Ranges!;
        _ = await Assert.That(aborted.Metadata.Decisions.Length).IsEqualTo(1);
        _ = await Assert.That(aborted.Metadata.Decisions[0].Aborted).IsTrue();
        _ = await Assert.That(aborted.Metadata.Decisions[0].Reservation).IsEqualTo(7UL);
        _ = await Assert.That(aborted.Revision).IsEqualTo(6UL);
        var release = new RangeCatalogCommand(RangeCatalogAction.Release, 11, first, Decision: 9, Cleanup: new HandoffLogPosition(30, 4));
        await BootstrapLog.AppendRangeAsync(log, 12, release, token);
        await BootstrapLog.AppendRangeAsync(log, 13, new RangeCatalogCommand(RangeCatalogAction.Reserve, 12, second), token);
        await BootstrapLog.AppendRangeAsync(log, 14, release with { ExpectedRevision = 13 }, token);
        _ = await log.AdvanceCommitAsync(14, token);
        var retried = (await store.ReplayCommittedAsync(log, genesis, token))!.Ranges!;
        _ = await Assert.That(retried.Metadata.Decisions.Length).IsEqualTo(2);
        var current = retried.Metadata.Decisions[1];
        _ = await Assert.That(current.Change.SameAs(second)).IsTrue();
        _ = await Assert.That(current).IsEqualTo(new RangeDecision(current.Change, 13));
        _ = await Assert.That(retried.Routes[0]).IsEqualTo(Parent);
    }

    /// <summary>A group with an elected term and an uncommitted no-op cannot receive ranges until both logs record their decisions.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WaitsForBothCommittedBoundaries(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-group-bootstrap");
        var genesis = await CreateGenesisAsync(directory, cancellationToken);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        await using (var catalog = Open(directory, CatalogLogCommand.GroupId))
        {
            await catalog.OpenSeededAsync(cancellationToken);
            var seed = Command(1, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest };
            await AppendCatalogAsync(catalog, seed, cancellationToken);
            await AppendCatalogAsync(catalog, Command(2, CatalogOperation.DeclareGroup) with { Plan = Group }, cancellationToken);
            _ = await catalog.AdvanceCommitAsync(1, cancellationToken);
            var beforePlacement = await store.ReplayCommittedAsync(catalog, genesis, cancellationToken);
            _ = await Assert.That(beforePlacement!.Groups).IsNull();

            await AppendCatalogAsync(catalog, BootstrapLog.Initial(3), cancellationToken);
            _ = await catalog.AdvanceCommitAsync(3, cancellationToken);
            var declared = await store.ReplayCommittedAsync(catalog, genesis, cancellationToken);
            _ = await Assert.That(declared!.Ranges!.Routes.IsEmpty).IsTrue();
            _ = await Assert.That(declared.Groups!.Placements[0].DeclaringRevision).IsEqualTo(2UL);

            var proof = await GetProofAsync(store, directory, cancellationToken);
            await AppendCatalogAsync(catalog, Command(4, CatalogOperation.GroupReady) with { Proof = proof }, cancellationToken);
            await AppendCatalogAsync(catalog, BootstrapLog.Initial(5), cancellationToken);
            _ = await catalog.AdvanceCommitAsync(4, cancellationToken);
            var ready = await store.ReplayCommittedAsync(catalog, genesis, cancellationToken);
            _ = await Assert.That(ready!.Groups!.Placements[0].Proof).IsEqualTo(proof);
            _ = await Assert.That(ready.Ranges!.Routes.IsEmpty).IsTrue();
            await AppendCatalogAsync(catalog, Command(6, CatalogOperation.DeclareGroup) with { Plan = Group with { PreferredLeader = "n2" } }, cancellationToken);
            await AppendCatalogAsync(catalog, Command(7, CatalogOperation.DeclareGroup) with { Plan = Group with { GroupId = Target.GroupId } }, cancellationToken);
            _ = await catalog.AdvanceCommitAsync(7, cancellationToken);
        }

        await using var restarted = Open(directory, CatalogLogCommand.GroupId);
        await restarted.OpenAsync(cancellationToken);
        var restored = await new CatalogCheckpointStore(directory, rangeFormat: true).ReplayCommittedAsync(restarted, genesis, cancellationToken);
        _ = await Assert.That(restored!.Revision).IsEqualTo(7UL);
        _ = await Assert.That(restored.Ranges!.Revision).IsEqualTo(5UL);
        _ = await Assert.That(restored.Ranges.Routes.Length).IsEqualTo(1);
        _ = await Assert.That(restored.Ranges.Routes[0]).IsEqualTo(
            new RangeRoute(RangeGroupAllocation.InitialRangeId(Cluster, 0), 0, RangeBoundaryCodec.EndOfSpace, Group.GroupId, 1));
        _ = await Assert.That(restored.Groups!.Placements.Length).IsEqualTo(1);
        _ = await Assert.That(restored.Groups.Placements[0].Plan.Matches(Group)).IsTrue();
    }

    private static async Task AppendCatalogAsync(FollowerLog log, CatalogLogCommand command, CancellationToken cancellationToken)
    {
        var entry = new FollowerLogEntry(command.Index, command.Term, CatalogLogCodec.Encode(command));
        var request = new FollowerLogAppendRequest("n1", command.Term, command.Index - 1, command.Index == 1 ? 0UL : 1UL, 0, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, cancellationToken)).Success).IsTrue();
    }

    private static CatalogLogCommand Command(ulong index, CatalogOperation operation) => new(CatalogLogCommand.RangeVersion, Cluster, index, 1, operation, null, null, null);

    private static async Task CommitPromotionAsync(
        FollowerLog catalog,
        CatalogCheckpointStore store,
        CatalogGenesisFile genesis,
        CatalogLearnerPromotion promoted,
        CancellationToken token)
    {
        await AppendCatalogAsync(catalog, Command(12, CatalogOperation.LearnerPromoted) with { LearnerPromotion = promoted with { ConfigurationIndex = 11 } }, token);
        await AppendCatalogAsync(catalog, Command(13, CatalogOperation.LearnerPromoted) with { LearnerPromotion = promoted with { OperationId = Id(69) } }, token);
        await AppendCatalogAsync(catalog, Command(14, CatalogOperation.LearnerPromoted) with { LearnerPromotion = promoted }, token);
        _ = await catalog.AdvanceCommitAsync(13, token);
        var stillPending = (await store.ReplayCommittedAsync(catalog, genesis, token))!.Groups!.Placements[0];
        _ = await Assert.That(stillPending.Learner!.Promotion).IsNull();
        _ = await Assert.That(stillPending.EffectiveVoters.AsSpan().SequenceEqual(Group.Voters.AsSpan())).IsTrue();

        await AppendCatalogAsync(catalog, Command(15, CatalogOperation.LearnerPromoted) with { LearnerPromotion = promoted with { ConfigurationIndex = 14 } }, token);
        _ = await catalog.AdvanceCommitAsync(15, token);
    }

    private static Task<CatalogGenesisFile> CreateGenesisAsync(string directory, CancellationToken cancellationToken) =>
        new CatalogGenesisStore(directory).AuthorizeAsync("n1", Manifest, cancellationToken);

    private static async Task<CatalogGroupProof> GetProofAsync(CatalogCheckpointStore store, string directory, CancellationToken cancellationToken)
    {
        await using var log = Open(directory, Group.StorageId);
        await log.OpenSeededAsync(cancellationToken);
        var voting = ReplicaVotingConfiguration.Stable(3);
        var config = new ReplicaVotingRecord(1, 1, Group.Voters, in voting);
        var bytes = new byte[ReplicaVotingRecordCodec.Measure(config)];
        ReplicaVotingRecordCodec.Write(config, bytes);
        var seed = new FollowerLogAppendRequest("n1", 1, 0, 0, 0, new[] { new FollowerLogEntry(1, 1, bytes) });
        _ = await Assert.That((await log.AppendAsync(seed, cancellationToken)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(1, cancellationToken)).Success).IsTrue();
        var noOp = new ReplicaMutationFactory(new StubCache(), Group.StorageId, 2, TimeProvider.System, NullLogger.Instance).PrepareLeaderTerm(2);
        var append = new FollowerLogAppendRequest("n1", 2, 1, 1, 1, new[] { new FollowerLogEntry(2, 2, noOp.CanonicalPayload) });
        _ = await Assert.That((await log.AppendAsync(append, cancellationToken)).Success).IsTrue();
        _ = await Assert.That(await store.ObserveReadyGroupAsync(Group.GroupId, log, 2, cancellationToken)).IsNull();
        _ = await Assert.That((await log.AdvanceCommitAsync(2, cancellationToken)).Success).IsTrue();
        return await Assert.That(await store.ObserveReadyGroupAsync(Group.GroupId, log, 2, cancellationToken)).IsNotNull();
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6000"),
        new Uri($"rediss://{name}.example:7200"));

    private static FollowerLog Open(string directory, string groupId) => new(
        directory,
        groupId,
        GroupComposition.Create(groupId),
        NullLogger<FollowerLog>.Instance,
        new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System },
        Cluster);

    private static class BootstrapLog
    {
        internal static async Task ActivatePrefixAsync(
            string directory,
            CatalogGenesisFile genesis,
            CatalogCheckpointStore store,
            RangeChange first,
            RangeChange last,
            CancellationToken token)
        {
            await using var log = Open(directory, CatalogLogCommand.GroupId);
            await PrepareServingMapAsync(log, genesis, token);
            await AppendRangeAsync(log, 7, new RangeCatalogCommand(RangeCatalogAction.Reserve, 6, first), token);
            await AppendRangeAsync(log, 8, new RangeCatalogCommand(RangeCatalogAction.Reserve, 7, Move(74)), token);
            await AppendRangeAsync(log, 9, new RangeCatalogCommand(RangeCatalogAction.Reserve, 8, last), token);
            await AppendRangeAsync(log, 10, new RangeCatalogCommand(RangeCatalogAction.Commit, 9, first, Barrier, Ready, Digest), token);
            await AppendRangeAsync(log, 11, new RangeCatalogCommand(RangeCatalogAction.Abort, 10, first), token);
            await AppendRangeAsync(log, 12, new RangeCatalogCommand(RangeCatalogAction.Publish, 11, first, Decision: 10, Applied: Ready), token);
            _ = await log.AdvanceCommitAsync(12, token);
            var checkpoint = (await store.ReplayCommittedAsync(log, genesis, token))!;
            await CheckDecisionAsync(checkpoint, first, 7, 10, 0);
            _ = await Assert.That(checkpoint.Ranges!.Metadata.Overlays.IsEmpty).IsTrue();
            _ = await Assert.That(checkpoint.Ranges.Routes[0]).IsEqualTo(Parent);
        }

        internal static Task AppendRangeAsync(FollowerLog log, ulong index, RangeCatalogCommand range, CancellationToken token) =>
            AppendCatalogAsync(log, Command(index, CatalogOperation.Range) with { Range = range }, token);

        internal static HandoffBoundary Boundary() => RangeHostingManifest.Boundary(Parent.End);

        internal static CatalogLogCommand Initial(ulong index, bool pair = false) => Command(index, CatalogOperation.Range) with
        {
            Range = new RangeCatalogCommand(
                RangeCatalogAction.Initial,
                index - 1,
                Owners: pair ? [Group.GroupId, Target.GroupId] : [Group.GroupId],
                Ids: pair ? [Parent.Id, Neighbor.Id] : [Parent.Id]),
        };

        internal static RangeChange Move(int id) => new(Id(69), Id(id), 1, 1, [Parent], [Parent with { Id = Id(id + 1), Owner = Target.GroupId, Epoch = 2 }]);

        internal static async Task PrepareServingMapAsync(FollowerLog log, CatalogGenesisFile genesis, CancellationToken token)
        {
            await log.OpenSeededAsync(token);
            await AppendCatalogAsync(log, Command(1, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest }, token);
            await AppendCatalogAsync(log, Command(2, CatalogOperation.DeclareGroup) with { Plan = Group }, token);
            await AppendCatalogAsync(log, Command(3, CatalogOperation.DeclareGroup) with { Plan = Target }, token);
            await AppendCatalogAsync(log, Command(4, CatalogOperation.GroupReady) with { Proof = new CatalogGroupProof(Group.GroupId, Group.OperationId, 2, 2, 1) }, token);
            await AppendCatalogAsync(log, Command(5, CatalogOperation.GroupReady) with { Proof = new CatalogGroupProof(Target.GroupId, Target.OperationId, 2, 2, 1) }, token);
            await AppendCatalogAsync(log, Initial(6, true), token);
        }

        internal static async Task VerifyPromotionAsync(
            string directory,
            CatalogGenesisFile genesis,
            (CatalogLearnerPlan Learner, CatalogLearnerProof Verified, CatalogLearnerPromotion Promoted) assignment,
            CancellationToken token)
        {
            var (learner, verified, promoted) = assignment;
            await using var restarted = Open(directory, CatalogLogCommand.GroupId);
            await restarted.OpenAsync(token);
            var recovered = await new CatalogCheckpointStore(directory, rangeFormat: true).ReplayCommittedAsync(restarted, genesis, token);
            var placement = recovered!.Groups!.Placements[0];
            _ = await Assert.That(placement.Learner).IsEqualTo(new CatalogLearnerAssignment(learner, 8, verified, 11, promoted, 14));
            _ = await Assert.That(placement.EffectiveVoters.AsSpan().SequenceEqual(["n1", "n2", "n4"])).IsTrue();
            _ = await Assert.That(placement.Plan.Voters.AsSpan().SequenceEqual(Group.Voters.AsSpan())).IsTrue();
            _ = await Assert.That(recovered.Ranges!.Revision).IsEqualTo(4UL);
        }
    }
}
