using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>The initial slot map requires a committed catalog authorization and a proven current-term data commit.</summary>
public sealed partial class CatalogGroupBootstrapTests
{
    private static readonly Guid Cluster = Id(30);
    private static readonly CatalogGroupPlan Group = new(Id(41), Id(42), "n1", ["n1", "n2", "n3"]);
    private static readonly CatalogGroupPlan Target = new(Id(43), Id(44), "n2", Group.Voters);
    private static readonly CatalogTransferDecision Ready = new(new(29, 4), new(33, 7), new string('a', 64));

    /// <summary>A group with an elected term and an uncommitted no-op cannot receive slots until both logs record their decisions.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WaitsForBothCommittedBoundaries(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-group-bootstrap");
        var genesis = await CreateGenesisAsync(directory, cancellationToken);
        var store = new CatalogCheckpointStore(directory);
        await using (var catalog = Open(directory, CatalogLogCommand.GroupId))
        {
            await catalog.OpenSeededAsync(cancellationToken);
            var seed = Command(1, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest };
            await AppendCatalogAsync(catalog, seed, cancellationToken);
            await AppendCatalogAsync(catalog, Command(2, CatalogOperation.DeclareGroup) with { Plan = Group }, cancellationToken);
            _ = await catalog.AdvanceCommitAsync(1, cancellationToken);
            var beforePlacement = await store.ReplayCommittedAsync(catalog, genesis, cancellationToken);
            _ = await Assert.That(beforePlacement!.Groups).IsNull();

            await AppendCatalogAsync(catalog, Command(3, CatalogOperation.PublishSlots) with { InitialOwners = [Group.GroupId] }, cancellationToken);
            _ = await catalog.AdvanceCommitAsync(3, cancellationToken);
            var declared = await store.ReplayCommittedAsync(catalog, genesis, cancellationToken);
            _ = await Assert.That(declared!.Slots).IsNull();
            _ = await Assert.That(declared.Groups!.Placements[0].DeclaringRevision).IsEqualTo(2UL);

            var proof = await GetProofAsync(store, directory, cancellationToken);
            await AppendCatalogAsync(catalog, Command(4, CatalogOperation.GroupReady) with { Proof = proof }, cancellationToken);
            await AppendCatalogAsync(catalog, Command(5, CatalogOperation.PublishSlots) with { InitialOwners = [Group.GroupId] }, cancellationToken);
            _ = await catalog.AdvanceCommitAsync(4, cancellationToken);
            var ready = await store.ReplayCommittedAsync(catalog, genesis, cancellationToken);
            _ = await Assert.That(ready!.Groups!.Placements[0].Proof).IsEqualTo(proof);
            _ = await Assert.That(ready.Slots).IsNull();
            await AppendCatalogAsync(catalog, Command(6, CatalogOperation.DeclareGroup) with { Plan = Group with { PreferredLeader = "n2" } }, cancellationToken);
            await AppendCatalogAsync(catalog, Command(7, CatalogOperation.DeclareGroup) with { Plan = Group with { GroupId = Target.GroupId } }, cancellationToken);
            _ = await catalog.AdvanceCommitAsync(7, cancellationToken);
        }

        await using var restarted = Open(directory, CatalogLogCommand.GroupId);
        await restarted.OpenAsync(cancellationToken);
        var restored = await new CatalogCheckpointStore(directory).ReplayCommittedAsync(restarted, genesis, cancellationToken);
        _ = await Assert.That(restored!.Revision).IsEqualTo(7UL);
        _ = await Assert.That(restored.Slots!.Revision).IsEqualTo(5UL);
        _ = await Assert.That(restored.Slots.Find(0)).IsEqualTo(new CatalogSlotRange(0, 16384, Group.GroupId, 1));
        _ = await Assert.That(restored.Slots.Find(16383).GroupId).IsEqualTo(Group.GroupId);
        _ = await Assert.That(restored.Groups!.Placements.Length).IsEqualTo(1);
        _ = await Assert.That(restored.Groups.Placements[0].Plan.Matches(Group)).IsTrue();
    }

    /// <summary>A committed retry cannot change a group's initial voters, and a foreign proof cannot enable it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReusesStablePlanAndRejectsForeignProof(CancellationToken cancellationToken)
    {
        using var directory = new TempDirectory("catalog-group-retry");
        var genesis = await CreateGenesisAsync(directory, cancellationToken);
        var store = new CatalogCheckpointStore(directory);
        await using var catalog = Open(directory, CatalogLogCommand.GroupId);
        await catalog.OpenSeededAsync(cancellationToken);
        await AppendCatalogAsync(catalog, Command(1, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest }, cancellationToken);
        await AppendCatalogAsync(catalog, Command(2, CatalogOperation.DeclareGroup) with { Plan = Group }, cancellationToken);
        await AppendCatalogAsync(catalog, Command(3, CatalogOperation.DeclareGroup) with { Plan = Group with { PreferredLeader = "n2" } }, cancellationToken);
        await AppendCatalogAsync(catalog, Command(4, CatalogOperation.DeclareGroup) with { Plan = Group with { GroupId = Id(43) } }, cancellationToken);
        var wrongPlacement = new CatalogGroupProof(Group.GroupId, Id(50), 2, 2, 1);
        await AppendCatalogAsync(catalog, Command(5, CatalogOperation.GroupReady) with { Proof = wrongPlacement }, cancellationToken);
        await AppendCatalogAsync(catalog, Command(6, CatalogOperation.PublishSlots) with { InitialOwners = [Group.GroupId] }, cancellationToken);
        _ = await catalog.AdvanceCommitAsync(6, cancellationToken);

        var replayed = await store.ReplayCommittedAsync(catalog, genesis, cancellationToken);
        _ = await Assert.That(replayed!.Revision).IsEqualTo(6UL);
        _ = await Assert.That(replayed.Groups!.Placements.Length).IsEqualTo(1);
        _ = await Assert.That(replayed.Groups.Placements[0].Plan.PreferredLeader).IsEqualTo("n1");
        _ = await Assert.That(replayed.Groups.Placements[0].Proof).IsNull();
        _ = await Assert.That(replayed.Slots).IsNull();
    }

    /// <summary>Only the committed promotion changes effective voters, preserving the founding plan and serving slot epoch.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LearnerPromotionReplaysExactly(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-learner-assignment");
        var genesis = await CreateGenesisAsync(directory, token);
        var store = new CatalogCheckpointStore(directory);
        var learner = new CatalogLearnerPlan(Id(64), Group.GroupId, "n4", "n3");
        var admission = new CatalogJoinRequest(Cluster, Id(63), CatalogMembership.AdmissionVersion, Node("n4", 4));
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
            await AppendCatalogAsync(catalog, Command(4, CatalogOperation.PublishSlots) with { InitialOwners = [Group.GroupId] }, token);
            await AppendCatalogAsync(catalog, Command(5, CatalogOperation.AssignLearner) with { Learner = learner }, token);
            await AppendCatalogAsync(catalog, Command(6, CatalogOperation.Admit) with { Join = admission, AuthenticatedNode = "n4" }, token);
            await AppendCatalogAsync(catalog, Command(7, CatalogOperation.AssignLearner) with { Learner = learner }, token);
            _ = await catalog.AdvanceCommitAsync(6, token);
            var beforeCommit = await store.ReplayCommittedAsync(catalog, genesis, token);
            _ = await Assert.That(beforeCommit!.Groups!.Placements[0].Learner).IsNull();

            await AppendCatalogAsync(catalog, Command(8, CatalogOperation.AssignLearner) with { Learner = learner with { ReplacedNodeId = "n2" } }, token);
            await AppendCatalogAsync(catalog, Command(9, CatalogOperation.LearnerReady) with { LearnerProof = verified with { OperationId = Id(67) } }, token);
            await AppendCatalogAsync(catalog, Command(10, CatalogOperation.LearnerReady) with { LearnerProof = verified }, token);
            _ = await catalog.AdvanceCommitAsync(9, token);
            var pending = await store.ReplayCommittedAsync(catalog, genesis, token);
            _ = await Assert.That(pending!.Groups!.Placements[0].Learner!.Proof).IsNull();
            await CommitPromotionAsync(catalog, store, genesis, promoted, token);
        }

        await using var restarted = Open(directory, CatalogLogCommand.GroupId);
        await restarted.OpenAsync(token);
        var recovered = await new CatalogCheckpointStore(directory).ReplayCommittedAsync(restarted, genesis, token);
        var placement = recovered!.Groups!.Placements[0];
        _ = await Assert.That(placement.Learner).IsEqualTo(new CatalogLearnerAssignment(learner, 7, verified, 10, promoted, 13));
        _ = await Assert.That(placement.EffectiveVoters.AsSpan().SequenceEqual(["n1", "n2", "n4"])).IsTrue();
        _ = await Assert.That(placement.Plan.Voters.AsSpan().SequenceEqual(Group.Voters.AsSpan())).IsTrue();
        _ = await Assert.That(recovered.Slots!.Revision).IsEqualTo(4UL);
    }

    /// <summary>Each data group has its own member width regardless of the metadata voter count.</summary>
    [Test]
    public async Task ResolvesGroupsWithDifferentWidths()
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("n1", 1), Node("n2", 2), Node("n3", 3)]);
        var genesis = CatalogMembership.Bootstrap(manifest, 1);
        var fourth = new CatalogJoinRequest(Cluster, Id(7), CatalogMembership.AdmissionVersion, Node("n4", 4));
        var fifth = new CatalogJoinRequest(Cluster, Id(8), CatalogMembership.AdmissionVersion, Node("n5", 5));
        var joined = genesis.ApplyAdmission(fourth, "n4", 2).Membership.ApplyAdmission(fifth, "n5", 3).Membership;
        var wide = new CatalogGroupPlan(Id(65), Id(66), "n5", ["n1", "n2", "n3", "n4", "n5"]);
        var directory = new CatalogGroupDirectory([], joined, 3).Declare(Group, joined, 4).Declare(wide, joined, 5);
        var checkpoint = new CatalogCheckpoint(Cluster, 5, null, joined) { Groups = directory };
        IReplicaGroupLocator locator = new CatalogReplicaLocator(manifest, () => checkpoint);

        _ = await Assert.That(locator.GetReplicaMembers(CatalogLogCommand.GroupId).AsSpan().SequenceEqual(Group.Voters.AsSpan())).IsTrue();
        _ = await Assert.That(locator.GetReplicaMembers(Group.StorageId).AsSpan().SequenceEqual(Group.Voters.AsSpan())).IsTrue();
        _ = await Assert.That(locator.GetReplicaMembers(wide.StorageId).AsSpan().SequenceEqual(wide.Voters.AsSpan())).IsTrue();
    }

    /// <summary>The slot map changes only after the last committed interval has an activation observation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task SlotMovesOnlyAfterFinalActivation(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-slot-activation");
        var genesis = await CreateGenesisAsync(directory, token);
        var store = new CatalogCheckpointStore(directory);
        var upper = new HandoffBoundary("ff", "af");
        await using (var log = Open(directory, CatalogLogCommand.GroupId))
        {
            await PrepareServingMapAsync(log, genesis, token);
            await AppendTransferAsync(log, 7, new(CatalogTransferAction.Claim, 0, 0, 0, Group.GroupId, Target.GroupId, 1), token);
            await AppendTransferAsync(log, 8, new(CatalogTransferAction.BeginBatch, 0, 7, 0, Upper: upper), token);
            await AppendTransferAsync(log, 9, new(CatalogTransferAction.Claim, 1, 0, 0, Group.GroupId, Target.GroupId, 1), token);
            await AppendTransferAsync(log, 10, new(CatalogTransferAction.Decide, 0, 7, 8, Decision: Ready), token);
            await AppendTransferAsync(log, 11, new(CatalogTransferAction.AbortBatch, 0, 7, 8), token);
            await AppendTransferAsync(log, 12, new(CatalogTransferAction.ObserveActivation, 0, 7, 8, Observation: Ready.Ready), token);
            _ = await log.AdvanceCommitAsync(12, token);
            var checkpoint = await store.ReplayCommittedAsync(log, genesis, token);
            _ = await Assert.That(checkpoint!.Transfers.Length).IsEqualTo(1);
            _ = await Assert.That(checkpoint.Transfers[0].Batch!.Decision).IsEqualTo(Ready);
            _ = await Assert.That(checkpoint.Transfers[0].Cursor).IsNull();
            _ = await Assert.That(checkpoint.Slots!.Find(0).GroupId).IsEqualTo(Group.GroupId);
        }

        CatalogSlotMap moved;
        await using (var resumed = Open(directory, CatalogLogCommand.GroupId))
        {
            await resumed.OpenAsync(token);
            await AppendTransferAsync(resumed, 13, new(CatalogTransferAction.ObserveActivation, 0, 7, 8, Observation: new(34, 7)), token);
            await AppendTransferAsync(resumed, 14, new(CatalogTransferAction.BeginBatch, 0, 7, 0), token);
            _ = await resumed.AdvanceCommitAsync(14, token);
            var prefix = await store.ReplayCommittedAsync(resumed, genesis, token);
            _ = await Assert.That(prefix!.Transfers[0].Cursor).IsEqualTo(upper);
            _ = await Assert.That(prefix.Transfers[0].Batch).IsNull();
            _ = await Assert.That(prefix.Slots!.Revision).IsEqualTo(6UL);

            await AppendTransferAsync(resumed, 15, new(CatalogTransferAction.BeginBatch, 0, 7, 0, CursorIndex: 13), token);
            await AppendTransferAsync(resumed, 16, new(CatalogTransferAction.Decide, 0, 7, 15, Decision: new(new(31, 5), new(38, 8), Ready.ManifestDigest)), token);
            await AppendTransferAsync(resumed, 17, new(CatalogTransferAction.ObserveActivation, 0, 7, 15, Observation: new(39, 8)), token);
            _ = await resumed.AdvanceCommitAsync(17, token);
            var completed = await store.ReplayCommittedAsync(resumed, genesis, token);
            _ = await Assert.That(completed!.Transfers.IsEmpty).IsTrue();
            _ = await Assert.That(completed.Slots!.Find(0)).IsEqualTo(new CatalogSlotRange(0, 1, Target.GroupId, 2));
            _ = await Assert.That(completed.Slots.Find(1).GroupId).IsEqualTo(Group.GroupId);
            moved = completed.Slots;
        }

        await VerifyStaleGenesisAfterRestartAsync(directory, genesis, moved, token);
    }

    /// <summary>An abort closes its attempt and a delayed abort receipt cannot clear the replacement attempt.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task StaleAbortCannotClearNewAttempt(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-slot-abort");
        var genesis = await CreateGenesisAsync(directory, token);
        var store = new CatalogCheckpointStore(directory);
        await using var log = Open(directory, CatalogLogCommand.GroupId);
        await PrepareServingMapAsync(log, genesis, token);
        await AppendTransferAsync(log, 7, new(CatalogTransferAction.Claim, 0, 0, 0, Group.GroupId, Target.GroupId, 1), token);
        await AppendTransferAsync(log, 8, new(CatalogTransferAction.BeginBatch, 0, 7, 0), token);
        await AppendTransferAsync(log, 9, new(CatalogTransferAction.AbortBatch, 0, 7, 8), token);
        await AppendTransferAsync(log, 10, new(CatalogTransferAction.Decide, 0, 7, 8, Decision: Ready), token);
        await AppendTransferAsync(log, 11, new(CatalogTransferAction.BeginBatch, 0, 7, 0), token);
        _ = await log.AdvanceCommitAsync(11, token);
        var aborted = await store.ReplayCommittedAsync(log, genesis, token);
        _ = await Assert.That(aborted!.Transfers[0].Batch!.IsAborted).IsTrue();
        _ = await Assert.That(aborted.Transfers[0].Batch!.AttemptIndex).IsEqualTo(8UL);
        _ = await Assert.That(aborted.Slots!.Revision).IsEqualTo(6UL);

        var observation = new CatalogTransferCommand(CatalogTransferAction.ObserveAbort, 0, 7, 8, Observation: new(30, 4));
        await AppendTransferAsync(log, 12, observation, token);
        await AppendTransferAsync(log, 13, new(CatalogTransferAction.BeginBatch, 0, 7, 0), token);
        await AppendTransferAsync(log, 14, observation, token);
        _ = await log.AdvanceCommitAsync(14, token);
        var retried = await store.ReplayCommittedAsync(log, genesis, token);
        _ = await Assert.That(retried!.Transfers[0].Batch).IsEqualTo(new CatalogTransferBatch(13, null));
        _ = await Assert.That(retried.Slots!.Find(0).GroupId).IsEqualTo(Group.GroupId);
    }

    private static async Task VerifyStaleGenesisAfterRestartAsync(
        string directory, CatalogGenesisFile genesis, CatalogSlotMap expected, CancellationToken token)
    {
        await using var reopened = Open(directory, CatalogLogCommand.GroupId);
        await reopened.OpenAsync(token);
        await AppendCatalogAsync(reopened, Command(18, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest }, token);
        await AppendCatalogAsync(reopened, Command(19, CatalogOperation.DeclareGroup) with { Plan = Group }, token);
        await AppendCatalogAsync(reopened, Command(20, CatalogOperation.PublishSlots) with { InitialOwners = [Group.GroupId] }, token);
        _ = await reopened.AdvanceCommitAsync(20, token);

        var restored = (await new CatalogCheckpointStore(directory).ReplayCommittedAsync(reopened, genesis, token))!;
        _ = await Assert.That(restored.Revision).IsEqualTo(20UL);
        _ = await Assert.That(restored.Slots!.Revision).IsEqualTo(expected.Revision);
        _ = await Assert.That(restored.Slots.Find(0)).IsEqualTo(expected.Find(0));
        _ = await Assert.That(restored.Slots.Find(1)).IsEqualTo(expected.Find(1));
        _ = await Assert.That(restored.Groups!.FindPlacement(Group.GroupId)!.DeclaringRevision).IsEqualTo(2UL);
    }

    private static async Task PrepareServingMapAsync(FollowerLog log, CatalogGenesisFile genesis, CancellationToken token)
    {
        await log.OpenSeededAsync(token);
        await AppendCatalogAsync(log, Command(1, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest }, token);
        await AppendCatalogAsync(log, Command(2, CatalogOperation.DeclareGroup) with { Plan = Group }, token);
        await AppendCatalogAsync(log, Command(3, CatalogOperation.DeclareGroup) with { Plan = Target }, token);
        await AppendCatalogAsync(log, Command(4, CatalogOperation.GroupReady) with { Proof = new(Group.GroupId, Group.OperationId, 2, 2, 1) }, token);
        await AppendCatalogAsync(log, Command(5, CatalogOperation.GroupReady) with { Proof = new(Target.GroupId, Target.OperationId, 2, 2, 1) }, token);
        await AppendCatalogAsync(log, Command(6, CatalogOperation.PublishSlots) with { InitialOwners = [Group.GroupId] }, token);
    }

    private static Task AppendTransferAsync(FollowerLog log, ulong index, CatalogTransferCommand transfer, CancellationToken token) =>
        AppendCatalogAsync(log, Command(index, CatalogOperation.Transfer) with { Transfer = transfer }, token);

    private static async Task CommitPromotionAsync(FollowerLog catalog, CatalogCheckpointStore store, CatalogGenesisFile genesis, CatalogLearnerPromotion promoted, CancellationToken token)
    {
        await AppendCatalogAsync(catalog, Command(11, CatalogOperation.LearnerPromoted) with { LearnerPromotion = promoted with { ConfigurationIndex = 11 } }, token);
        await AppendCatalogAsync(catalog, Command(12, CatalogOperation.LearnerPromoted) with { LearnerPromotion = promoted with { OperationId = Id(69) } }, token);
        await AppendCatalogAsync(catalog, Command(13, CatalogOperation.LearnerPromoted) with { LearnerPromotion = promoted }, token);
        _ = await catalog.AdvanceCommitAsync(12, token);
        var stillPending = (await store.ReplayCommittedAsync(catalog, genesis, token))!.Groups!.Placements[0];
        _ = await Assert.That(stillPending.Learner!.Promotion).IsNull();
        _ = await Assert.That(stillPending.EffectiveVoters.AsSpan().SequenceEqual(Group.Voters.AsSpan())).IsTrue();

        await AppendCatalogAsync(catalog, Command(14, CatalogOperation.LearnerPromoted) with { LearnerPromotion = promoted with { ConfigurationIndex = 14 } }, token);
        _ = await catalog.AdvanceCommitAsync(14, token);
    }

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
        _ = await log.AdvanceCommitAsync(1, cancellationToken);
        var noOp = new ReplicaMutationFactory(new StubCache(), Group.StorageId, 2, TimeProvider.System, NullLogger.Instance).PrepareLeaderTerm(2);
        var append = new FollowerLogAppendRequest("n1", 2, 1, 1, 1, new[] { new FollowerLogEntry(2, 2, noOp.CanonicalPayload) });
        _ = await Assert.That((await log.AppendAsync(append, cancellationToken)).Success).IsTrue();
        _ = await Assert.That(await store.ObserveReadyGroupAsync(Group.GroupId, log, 2, cancellationToken)).IsNull();
        _ = await log.AdvanceCommitAsync(2, cancellationToken);
        return (await store.ObserveReadyGroupAsync(Group.GroupId, log, 2, cancellationToken))!;
    }

    private static Task<CatalogGenesisFile> CreateGenesisAsync(string directory, CancellationToken cancellationToken)
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("n1", 1), Node("n2", 2), Node("n3", 3)]);
        return new CatalogGenesisStore(directory).AuthorizeAsync("n1", manifest, cancellationToken);
    }

    private static FollowerLog Open(string directory, string groupId) =>
        new(directory, groupId, GroupComposition.Create(groupId), NullLogger<FollowerLog>.Instance, TimeProvider.System);

    private static CatalogLogCommand Command(ulong index, CatalogOperation operation) =>
        new(CatalogLogCommand.CurrentVersion, Cluster, index, 1, operation, null, null, null);

    private static async Task AppendCatalogAsync(FollowerLog log, CatalogLogCommand command, CancellationToken cancellationToken)
    {
        var entry = new FollowerLogEntry(command.Index, command.Term, CatalogLogCodec.Encode(command));
        var request = new FollowerLogAppendRequest("n1", command.Term, command.Index - 1, command.Index == 1 ? 0UL : 1UL, 0, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, cancellationToken)).Success).IsTrue();
    }

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6000"),
        new Uri($"rediss://{name}.example:7200"));

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
