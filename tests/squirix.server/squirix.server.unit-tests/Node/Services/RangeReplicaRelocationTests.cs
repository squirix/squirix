using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>AR05 and AR40. A relocation is a durable plan, not an extra voter or a leadership lease.</summary>
public sealed class RangeReplicaRelocationTests
{
    private static readonly Guid Group = Guid.NewGuid();

    private static readonly RangePlacementIntent Intent = new(
        Guid.NewGuid(),
        1,
        4,
        RangePlacementKind.Replica,
        Group,
        Guid.Empty,
        "delta",
        0,
        Guid.Empty,
        "charlie",
        8400,
        9000,
        6900,
        100,
        1024,
        120);

    private static readonly CatalogLearnerPromotion Promotion = new(Group, Intent.Id, 10, 4);

    /// <summary>Checks that final majority requires one current leader and exact stable voters.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task MajorityNeedsLeaderAndStableVoters(CancellationToken token)
    {
        var (state, genesis) = Pending();
        var assignment = await NextAsync(state, token);
        var group = Placement(Ready(Replay(state, genesis, assignment!), genesis));
        var leader = Status(true);
        var voter = Status(false);
        var joint = new ReplicaVotingRecord(9, 4, ["alpha", "bravo", "charlie", "delta"], new ReplicaVotingConfiguration(4, 7, 11));
        var old = new ReplicaVotingRecord(8, 3, ["alpha", "bravo", "charlie"], ReplicaVotingConfiguration.Stable(3));
        _ = await Assert.That(RangeReplicaRelocation.Confirm(group, [leader, null, voter])).IsEqualTo(Promotion);
        _ = await Assert.That(RangeReplicaRelocation.Confirm(group, [voter, null, voter])).IsNull();
        _ = await Assert.That(RangeReplicaRelocation.Confirm(group, [leader, leader, voter])).IsNull();
        _ = await Assert.That(RangeReplicaRelocation.Confirm(group, [leader, voter, voter with { Term = 6 }])).IsNull();
        _ = await Assert.That(RangeReplicaRelocation.Confirm(group, [leader, voter with { CommitIndex = 9 }, null])).IsNull();
        _ = await Assert.That(RangeReplicaRelocation.Confirm(group, [leader with { CommittedVoting = joint }, voter with { CommittedVoting = joint }, null])).IsNull();
        _ = await Assert.That(RangeReplicaRelocation.Confirm(group, [leader with { CommittedVoting = old }, voter with { CommittedVoting = old }, null])).IsNull();
    }

    /// <summary>Checks that resume after lost replies with new leader and promoted replica unavailable.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task NewLeaderResumesWithoutPromotedPeer(CancellationToken token)
    {
        var (state, genesis) = Pending();
        var assign = await NextAsync(state, token);
        state = Restore(Replay(state, genesis, assign!));
        var learner = Placement(state).Learner!;
        _ = await Assert.That(learner.Plan).IsEqualTo(new CatalogLearnerPlan(Intent.Id, Group, "delta", "charlie"));
        _ = await Assert.That(Placement(state).EffectiveVoters.Contains("delta", StringComparer.Ordinal)).IsFalse();
        state = Replay(state, genesis, assign!);
        _ = await Assert.That(Placement(state).Learner).IsEqualTo(learner);
        state = Pause(state);
        _ = await Assert.That(await NextAsync(state, token)).IsNull();
        var premature = Command(state, new RangePlacementIntentCommand(state.Revision, Intent, true));
        state = Replay(state, genesis, premature);
        _ = await Assert.That(state.Ranges!.Metadata.Placement.Pending).IsEqualTo(Intent);

        state = Restore(Ready(state, genesis));
        _ = await Assert.That(Placement(state).EffectiveVoters.Contains("charlie", StringComparer.Ordinal)).IsTrue();
        var unavailable = await RangeReplicaRelocation.NextAsync(state, Intent, NoQuorumAsync, token);
        _ = await Assert.That(unavailable).IsNull();
        var publish = await RangeReplicaRelocation.NextAsync(state, Intent, FinalQuorumAsync, token);
        _ = await Assert.That(publish!.Operation).IsEqualTo(CatalogOperation.LearnerPromoted);
        _ = await Assert.That(publish.LearnerPromotion).IsEqualTo(Promotion);
        var published = Restore(Replay(state, genesis, publish));
        _ = await Assert.That(Placement(published).EffectiveVoters.Contains("charlie", StringComparer.Ordinal)).IsFalse();
        _ = await Assert.That(Placement(published).EffectiveVoters.Contains("delta", StringComparer.Ordinal)).IsTrue();
        _ = await Assert.That(published.Ranges!.Metadata.Placement.Pending).IsEqualTo(Intent);
        _ = await Assert.That(await RangeReplicaRelocation.NextAsync(published, Intent, NoQuorumAsync, token)).IsNull();

        var other = Promotion with { ConfigurationIndex = 11 };
        var mismatch = Command(published, new RangePlacementIntentCommand(published.Revision, Intent, true, Promoted: other));
        published = Replay(published, genesis, mismatch);
        _ = await Assert.That(published.Ranges!.Metadata.Placement.Pending).IsEqualTo(Intent);
        var finish = await RangeReplicaRelocation.NextAsync(published, Intent, FinalQuorumAsync, token);
        var done = Restore(Replay(published, genesis, finish!));
        _ = await Assert.That(done.Ranges!.Metadata.Placement.Pending).IsNull();
        _ = await Assert.That(done.Ranges.Metadata.Placement.Promotion).IsEqualTo(Promotion);
        _ = await Assert.That(await NextAsync(done, token)).IsNull();
        return;

        static Task<CatalogLearnerPromotion?> NoQuorumAsync(CatalogGroupPlacement group, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            return Task.FromResult(RangeReplicaRelocation.Confirm(group, [null, Status(true), null]));
        }

        static Task<CatalogLearnerPromotion?> FinalQuorumAsync(CatalogGroupPlacement group, CancellationToken cancellation)
        {
            cancellation.ThrowIfCancellationRequested();
            return Task.FromResult(RangeReplicaRelocation.Confirm(group, [Status(false), Status(true), null]));
        }
    }

    /// <summary>Checks that delayed assignment cannot cross pause or another intent.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task PauseOrNewIntentBlocksAssignment(CancellationToken token)
    {
        var (state, genesis) = Pending();
        _ = await Assert.That(await NextAsync(state, token, Intent with { Id = Guid.NewGuid() })).IsNull();
        var proposal = await NextAsync(state, token);
        _ = await Assert.That(proposal!.Intent!.AssignReplica).IsTrue();
        var paused = Pause(state);
        var delayed = Replay(paused, genesis, proposal);
        _ = await Assert.That(Placement(delayed).Learner).IsNull();
        var restamped = proposal with { Intent = proposal.Intent with { ExpectedRevision = delayed.Revision } };
        var rejected = Replay(delayed, genesis, restamped);
        _ = await Assert.That(Placement(rejected).Learner).IsNull();
        var abandon = await NextAsync(rejected, token);
        var closed = Replay(rejected, genesis, abandon!);
        _ = await Assert.That(closed.Ranges!.Metadata.Placement.Completed).IsEqualTo(Intent);
        _ = await Assert.That(closed.Ranges.Metadata.Placement.Promotion).IsNull();
        _ = await Assert.That(Placement(closed).Learner).IsNull();
        _ = await Assert.That(await NextAsync(closed, token)).IsNull();
    }

    private static CatalogLogCommand Command(CatalogCheckpoint state, RangePlacementIntentCommand command) => new(
        CatalogLogCommand.RangeVersion,
        state.ClusterId,
        0,
        0,
        CatalogOperation.PlacementIntent,
        null,
        null,
        null,
        Intent: command);

    private static Task<CatalogLogCommand?> NextAsync(CatalogCheckpoint state, CancellationToken token, RangePlacementIntent? intent = null) => RangeReplicaRelocation.NextAsync(
        state,
        intent ?? Intent,
        static (_, _) => throw new InvalidOperationException("The assignment has no committed catch-up proof."),
        token);

    private static CatalogCheckpoint Pause(CatalogCheckpoint state)
    {
        var current = state.Ranges!;
        var policy = current.Metadata.Policy with { Revision = state.Revision + 1, Paused = true };
        return state with { Revision = policy.Revision, Ranges = current with { Metadata = current.Metadata with { Policy = policy } } };
    }

    private static (CatalogCheckpoint State, CatalogGenesisFile Genesis) Pending()
    {
        var alpha = Node("alpha");
        var bravo = Node("bravo");
        var charlie = Node("charlie");
        var delta = Node("delta");
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Guid.NewGuid(), [alpha, bravo, charlie]);
        var members = CatalogMembership.Bootstrap(manifest, 1).Admissions.Add(new CatalogAdmission(delta, Guid.NewGuid(), 5));
        var membership = new CatalogMembership(manifest.ClusterId, 5, members, true);
        var budget = new RangePlacementBudget(
            1,
            3,
            256,
            3,
            2,
            [Host(alpha), Host(bravo), Host(charlie), Host(delta) with { EnrolledAt = 6, Foreground = new RangeForegroundBudget(100, 0, 100, 10) }]);
        var plan = new CatalogGroupPlan(Guid.NewGuid(), Group, "alpha", ["alpha", "bravo", "charlie"]);
        var placement = new CatalogGroupPlacement(plan, 2, new CatalogGroupProof(Group, plan.OperationId, 2, 2, 1), 3);
        var policy = new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1) { Execution = new RangePlacementExecution(false, true, false, false, false) };
        var state = new CatalogCheckpoint(manifest.ClusterId, 6, membership)
        {
            Groups = new CatalogGroupDirectory([placement], membership, 6),
            Ranges = new RangeCatalogState(
                4,
                [new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Group, 1)],
                new RangeCatalogMetadata(policy, [], [], []) { Budget = budget }),
        };
        var genesis = new CatalogGenesisFile("alpha", alpha.Incarnation, manifest, new string('a', 64));
        return (Replay(state, genesis, Command(state, new RangePlacementIntentCommand(state.Revision, Intent))), genesis);

        static CatalogNodeIdentity Node(string name)
        {
            return new CatalogNodeIdentity(
                name,
                Guid.NewGuid(),
                new Uri($"https://{name}.example:5100"),
                new Uri($"https://{name}.example:6100"),
                new Uri($"rediss://{name}.example:7100"));
        }

        static RangePlacementBudgetHost Host(CatalogNodeIdentity node)
        {
            return new RangePlacementBudgetHost(
                node.NodeId,
                node.Incarnation,
                node.NodeId,
                node.NodeId,
                true,
                64,
                32,
                new RangePlacementResources(100, 100, 100, 100, 100),
                default,
                new RangePlacementResources(1, 1, 1, 1, 1));
        }
    }

    private static CatalogGroupPlacement Placement(CatalogCheckpoint state) => state.Groups!.FindPlacement(Group)!;

    private static CatalogCheckpoint Ready(CatalogCheckpoint state, CatalogGenesisFile genesis) => Replay(
        state,
        genesis,
        new CatalogLogCommand(
            CatalogLogCommand.RangeVersion,
            state.ClusterId,
            0,
            0,
            CatalogOperation.LearnerReady,
            null,
            null,
            null,
            LearnerProof: new CatalogLearnerProof(Group, Intent.Id, 3, 7)));

    private static CatalogCheckpoint Replay(CatalogCheckpoint state, CatalogGenesisFile genesis, CatalogLogCommand command)
    {
        var log = command with { Index = state.Revision + 1, Term = 3 };
        var entry = new FollowerLogEntry(log.Index, log.Term, CatalogLogCodec.Encode(log));
        return CatalogLogApply.Apply(state, genesis, in entry, true);
    }

    private static CatalogCheckpoint Restore(CatalogCheckpoint state) => CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(state));

    private static ReplicaMemberStatus Status(bool leads) => new(GroupMemberState.Complete, true, default, 1, string.Empty, 5)
    {
        Leads = leads,
        CommittedVoting = new ReplicaVotingRecord(10, 4, ["alpha", "bravo", "charlie", "delta"], new ReplicaVotingConfiguration(4, 11, 11)),
        CommitIndex = 11,
        LastLogIndex = 11,
        LastLogTerm = 5,
    };
}
