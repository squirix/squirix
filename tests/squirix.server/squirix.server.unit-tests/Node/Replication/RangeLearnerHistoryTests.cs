using System;
using System.Collections.Immutable;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks recovery across consecutive voter replacements in the same data group.</summary>
public sealed class RangeLearnerHistoryTests
{
    /// <summary>Only the current, enabled operator request may enroll a nonvoting replacement.</summary>
    [Test]
    public async Task AssignmentChecksPolicyAndCapacity()
    {
        var (beforeMap, budget, first) = Create();
        var metadata = beforeMap.Ranges!.Metadata;
        var policy = metadata.Policy with { ObserveOnly = false, Execution = metadata.Policy.Execution with { Replica = true } };
        var enabled = metadata with { Policy = policy };
        var route = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, first.GroupId, 1);
        var state = beforeMap with { Revision = 10, Ranges = new RangeCatalogState(10, [route], enabled) };
        var learner = new CatalogLearnerPlan(Guid.NewGuid(), first.GroupId, "e", "d");
        var command = new RangeCatalogCommand(RangeCatalogAction.AssignReplica, state.Revision, Learner: learner);
        _ = await Assert.That(budget.AllowsLearner(state, learner)).IsTrue();
        await RefuseAsync(beforeMap with { Ranges = beforeMap.Ranges with { Metadata = enabled } }, command with { ExpectedRevision = beforeMap.Revision });
        await RefuseAsync(state, command with { ExpectedRevision = state.Revision - 1 });
        await RefuseAsync(state, command with { Learner = learner with { ReplacedNodeId = "c" } });
        await RefuseAsync(state, command with { Learner = learner with { CandidateNodeId = "a" } });
        await RefuseAsync(With(enabled with { Policy = policy with { Paused = true } }), command);
        await RefuseAsync(With(enabled with { Policy = policy with { ObserveOnly = true } }), command);
        await RefuseAsync(With(enabled with { Policy = policy with { Execution = default } }), command);
        await RefuseAsync(With(enabled with { Budget = budget with { Hosts = budget.Hosts.RemoveAt(4) } }), command);

        var intent = new RangePlacementIntent(
            Guid.NewGuid(),
            policy.Revision,
            10,
            RangePlacementKind.Replica,
            first.GroupId,
            Guid.Empty,
            "f",
            0,
            Guid.Empty,
            "b",
            8400,
            9000,
            6900,
            100,
            1024,
            120);
        var busy = With(enabled with { Placement = new RangePlacementQueue(intent, 11, null, 0, 0) }) with { Revision = 11 };
        await RefuseAsync(busy, command with { ExpectedRevision = busy.Revision });

        var recovered = await VerifyMoveAsync(state, learner, command);
        await VerifyRecoveredAssignmentAsync(recovered, first.GroupId, learner, route);
        await RefuseAsync(recovered, command);
        await RefuseAsync(recovered, command with { ExpectedRevision = recovered.Revision });
        await RefuseAsync(recovered, command with { ExpectedRevision = recovered.Revision, Learner = learner with { CandidateNodeId = "f" } });
        return;

        CatalogCheckpoint With(RangeCatalogMetadata value)
        {
            return state with { Ranges = state.Ranges with { Metadata = value } };
        }

        static async Task RefuseAsync(CatalogCheckpoint current, RangeCatalogCommand request)
        {
            var next = RangeDecisionLedger.Apply(current, request, current.Revision + 1, 3);
            _ = await Assert.That(next == current).IsTrue();
        }
    }

    /// <summary>A fresh replacement remains a learner until a fresh final configuration is published.</summary>
    [Test]
    public async Task ResumesReplacementFromLastFinalVoters()
    {
        var (state, budget, first) = Create();
        var membership = state.Membership!;
        var next = new CatalogLearnerPlan(Guid.NewGuid(), first.GroupId, "e", "d");
        var departed = next with { CandidateNodeId = "c" };
        _ = await Assert.That(budget.AllowsLearner(state, departed)).IsFalse();
        _ = await Assert.That(state.Groups!.AssignLearner(departed, membership, 10) == state.Groups).IsTrue();
        _ = await Assert.That(budget.AllowsLearner(state, next)).IsTrue();
        var pending = state with { Groups = state.Groups.AssignLearner(next, membership, 10), Revision = 10 };
        var restored = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(pending));
        state.ValidateSuccessor(restored);
        var groups = restored.Groups!;
        var placement = groups.FindPlacement(first.GroupId)!;
        _ = await Assert.That(placement.PriorLearners.Length).IsEqualTo(1);
        _ = await Assert.That(placement.EffectiveVoters.AsSpan().SequenceEqual(["a", "b", "d"])).IsTrue();
        _ = await Assert.That(placement.PreferredVoter).IsEqualTo("a");
        _ = await Assert.That(placement.EffectivePromotion!.ConfigurationIndex).IsEqualTo(4UL);
        _ = await Assert.That(budget.AllowsLearner(restored, next with { OperationId = Guid.NewGuid() })).IsFalse();
        _ = await Assert.That(groups.RecordLearnerProof(new CatalogLearnerProof(first.GroupId, first.OperationId, 3, 5), membership, 11) == groups).IsTrue();
        _ = await Assert.That(groups.RecordLearnerProof(new CatalogLearnerProof(first.GroupId, next.OperationId, 3, 3), membership, 11) == groups).IsTrue();
        _ = await Assert.That(groups.RecordLearnerProof(new CatalogLearnerProof(first.GroupId, next.OperationId, 2, 5), membership, 11) == groups).IsTrue();
        var proven = groups.RecordLearnerProof(new CatalogLearnerProof(first.GroupId, next.OperationId, 3, 4), membership, 11);
        _ = await Assert.That(proven.FindPlacement(first.GroupId)!.EffectiveVoters.Contains("e", StringComparer.Ordinal)).IsFalse();
        var caughtUp = Move(state, next).Prepare(restored with { Groups = proven, Revision = 11 }, out _);
        _ = await Assert.That(caughtUp?.Outcome).IsEqualTo(ClusterCommandOutcome.Accepted);
        var assignment = proven.FindPlacement(first.GroupId)!.Learner!;
        var record = await VerifyQuorumAsync(assignment, placement.StorageId);
        var final = proven.RecordLearnerPromotion(new CatalogLearnerPromotion(first.GroupId, next.OperationId, record.Index, record.Term), membership, 12);
        var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(restored with { Revision = 12, Groups = final }));
        state.ValidateSuccessor(recovered);
        restored.ValidateSuccessor(recovered);
        await VerifyPromotionsAsync(state, recovered, first, next);
        var promoted = recovered.Groups!.FindPlacement(first.GroupId)!;
        _ = await Assert.That(promoted.EffectiveVoters.AsSpan().SequenceEqual(["a", "b", "e"])).IsTrue();
        _ = await Assert.That(promoted.PreferredVoter).IsEqualTo("a");
        _ = await Assert.That(promoted.IsAssigned("d")).IsFalse();
        var another = first with { CandidateNodeId = "f", ReplacedNodeId = "e" };
        _ = await Assert.That(budget.AllowsLearner(recovered, another)).IsFalse();
        _ = await Assert.That(final.AssignLearner(another, membership, 13) == final).IsTrue();
        _ = await Assert.That(budget.AllowsLearner(recovered, another with { OperationId = Guid.NewGuid() })).IsTrue();
    }

    /// <summary>Recovery cannot rewrite a former authorization or spend space reserved for an old copy.</summary>
    [Test]
    public async Task RetainsTombstonesAndStorageCharges()
    {
        var (state, budget, first) = Create();
        var membership = state.Membership!;
        var next = new CatalogLearnerPlan(Guid.NewGuid(), first.GroupId, "e", "d");
        var pending = state.Groups!.AssignLearner(next, membership, 10);
        var host = budget.Hosts[2] with { Reserved = new RangePlacementResources(0, 70, 0, 0, 0) };
        var limited = budget with { Hosts = budget.Hosts.SetItem(2, host) };
        _ = await Assert.That(limited.FitsExisting(state)).IsFalse();
        _ = await Assert.That(limited.AllowsLearner(state, next)).IsFalse();
        _ = await Assert.That(limited.FitsExisting(state with { Groups = pending, Revision = 10 })).IsFalse();
        var placement = pending.FindPlacement(first.GroupId)!;
        var prior = placement.PriorLearners[0];
        var rewritten = prior with { Promotion = prior.Promotion! with { ConfigurationIndex = 5 } };
        var changed = new CatalogGroupDirectory([placement with { PriorLearners = [rewritten] }], membership, 11);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((pending, changed), static item => item.pending.ValidateSuccessor(item.changed, 10));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (placement, membership),
            static item => _ = new CatalogGroupDirectory([item.placement with { PriorLearners = [] }], item.membership, 11));
    }

    private static async Task<CatalogCheckpoint> VerifyMoveAsync(CatalogCheckpoint state, CatalogLearnerPlan learner, RangeCatalogCommand command)
    {
        var move = Move(state, learner);
        _ = await Assert.That(move.Prepare(state, out var proposal)).IsNull();
        _ = await Assert.That(proposal!.Range).IsEqualTo(command);
        var collision = Move(state, learner with { OperationId = state.Groups!.Placements[0].Plan.OperationId });
        _ = await Assert.That(collision.Prepare(state, out _)?.Code).IsEqualTo(ClusterCommandCode.OperationConflict);
        var stale = Move(state, learner, Guid.NewGuid());
        _ = await Assert.That(stale.Prepare(state, out _)?.Code).IsEqualTo(ClusterCommandCode.InvalidAdmission);
        var recovered = ReplayAssignment(state, command);
        var accepted = GroupCommands.Evaluate(recovered, proposal);
        _ = await Assert.That(accepted.Outcome).IsEqualTo(ClusterCommandOutcome.Accepted);
        _ = await Assert.That(accepted.Operation?.TerminalRevision).IsNull();
        _ = await Assert.That(move.Prepare(recovered, out _)?.Operation?.OperationRef).IsEqualTo(accepted.Operation!.OperationRef);
        return recovered;
    }

    private static async Task VerifyPromotionsAsync(CatalogCheckpoint state, CatalogCheckpoint recovered, CatalogLearnerPlan first, CatalogLearnerPlan next)
    {
        var prior = Move(state, first).Prepare(recovered, out var replay);
        _ = await Assert.That(replay).IsNull();
        _ = await Assert.That(prior?.Outcome).IsEqualTo(ClusterCommandOutcome.Completed);
        _ = await Assert.That(prior?.Operation?.TerminalRevision).IsEqualTo(9UL);
        _ = await Assert.That(Move(state, next).Prepare(recovered, out _)?.Operation?.TerminalRevision).IsEqualTo(12UL);
        var changed = Move(state, first, Guid.NewGuid());
        _ = await Assert.That(changed.Prepare(recovered, out _)?.Code).IsEqualTo(ClusterCommandCode.OperationConflict);
    }

    private static MoveReplicaCommand Move(CatalogCheckpoint state, CatalogLearnerPlan plan, Guid? admission = null)
    {
        var candidate = state.Membership!.HistoricalAdmission(plan.CandidateNodeId)!;
        var replaced = state.Membership.HistoricalAdmission(plan.ReplacedNodeId)!;
        var request = new MoveReplicaRequest
        {
            ClusterId = state.ClusterId,
            ExpectedCatalogRevision = state.Revision,
            GroupId = plan.GroupId,
            OperationId = plan.OperationId,
            AdmissionId = admission ?? candidate.OperationId,
            Target = new ClusterNodeReference { NodeId = plan.CandidateNodeId, Incarnation = candidate.Node.Incarnation },
            ReplacedVoter = new ClusterNodeReference { NodeId = plan.ReplacedNodeId, Incarnation = replaced.Node.Incarnation },
        };
        return new MoveReplicaCommand(request);
    }

    private static (CatalogCheckpoint State, RangePlacementBudget Budget, CatalogLearnerPlan First) Create()
    {
        var cluster = Guid.NewGuid();
        var admissions = ImmutableArray.CreateBuilder<CatalogAdmission>();
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>();
        foreach (var id in new[] { "a", "b", "c", "d", "e", "f" })
        {
            var node = new CatalogNodeIdentity(
                id,
                Guid.NewGuid(),
                new Uri($"https://{id}.example:5100"),
                new Uri($"https://{id}.example:6100"),
                new Uri($"rediss://{id}.example:7100"));
            var (revision, operation) = id switch
            {
                "d" => (2UL, Guid.NewGuid()),
                "e" => (3UL, Guid.NewGuid()),
                "f" => (4UL, Guid.NewGuid()),
                _ => (1UL, Guid.Empty),
            };
            admissions.Add(new CatalogAdmission(node, operation, revision));
            hosts.Add(
                new RangePlacementBudgetHost(
                    id,
                    node.Incarnation,
                    id,
                    id,
                    true,
                    64,
                    32,
                    new RangePlacementResources(100, 100, 100, 100, 100),
                    default,
                    new RangePlacementResources(10, 10, 10, 10, 10)));
        }

        var membership = new CatalogMembership(cluster, 4, admissions.ToImmutable(), true);
        var plan = new CatalogGroupPlan(Guid.NewGuid(), Guid.NewGuid(), "c", ["a", "b", "c"]);
        var first = new CatalogLearnerPlan(Guid.NewGuid(), plan.GroupId, "d", "c");
        var groups = new CatalogGroupDirectory([new CatalogGroupPlacement(plan, 5, null, 0)], membership, 5)
                    .MarkReady(new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1), membership, 6).AssignLearner(first, membership, 7)
                    .RecordLearnerProof(new CatalogLearnerProof(plan.GroupId, first.OperationId, 2, 3), membership, 8).RecordLearnerPromotion(
                         new CatalogLearnerPromotion(plan.GroupId, first.OperationId, 4, 3),
                         membership,
                         9);
        var budget = new RangePlacementBudget(1, 3, 256, 3, 2, hosts.ToImmutable());
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []) { Budget = budget };
        var state = new CatalogCheckpoint(cluster, 9, membership) { Groups = groups, Ranges = new RangeCatalogState(0, [], metadata) };
        return (state, budget, first);
    }

    private static CatalogCheckpoint ReplayAssignment(CatalogCheckpoint state, RangeCatalogCommand command)
    {
        var log = new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 11, 3, CatalogOperation.Range, null, null, null, Range: command);
        var entry = new FollowerLogEntry(log.Index, log.Term, CatalogLogCodec.Encode(log));
        var decoded = CatalogLogCodec.Decode(in entry);
        var assigned = RangeDecisionLedger.Apply(state, decoded.Range!, decoded.Index, decoded.Term);
        var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(assigned));
        state.ValidateSuccessor(recovered);
        return recovered;
    }

    private static async Task<ReplicaVotingRecord> VerifyQuorumAsync(CatalogLearnerAssignment assignment, string storageId)
    {
        var stable = new ReplicaVotingConfiguration(4, 0b1011, 0b1011);
        var status = new FollowerLogStatus(storageId, default, 1, 3, "a", 4, 3, 4, 4, FollowerLogReadiness.Ready, GroupMemberState.Complete)
        {
            VotingConfiguration = new ReplicaVotingRecord(4, 3, ["a", "b", "c", "d"], in stable),
        };
        var joint = ReplicaVotingChange.Next(assignment, in status, "a")!;
        _ = await Assert.That(joint.Members.AsSpan().SequenceEqual(["a", "b", "e", "d"])).IsTrue();
        _ = await Assert.That(joint.Voting.HasQuorum(0b1001)).IsFalse();
        _ = await Assert.That(joint.Voting.HasQuorum(0b0101)).IsFalse();
        _ = await Assert.That(joint.Voting.HasQuorum(0b1101)).IsTrue();
        var committed = status with { VotingConfiguration = joint, LastLogIndex = joint.Index, CommitIndex = joint.Index };
        var record = ReplicaVotingChange.Next(assignment, in committed, "a")!;
        _ = await Assert.That(record.IsJoint).IsFalse();
        return record;
    }

    private static async Task VerifyRecoveredAssignmentAsync(CatalogCheckpoint recovered, Guid groupId, CatalogLearnerPlan learner, RangeRoute route)
    {
        _ = await Assert.That(recovered.Revision).IsEqualTo(11UL);
        var placement = recovered.Groups!.FindPlacement(groupId)!;
        _ = await Assert.That(placement.Learner).IsEqualTo(new CatalogLearnerAssignment(learner, 11));
        _ = await Assert.That(placement.EffectiveVoters.AsSpan().SequenceEqual(["a", "b", "d"])).IsTrue();
        _ = await Assert.That(placement.EffectivePromotion!.ConfigurationIndex).IsEqualTo(4UL);
        _ = await Assert.That(recovered.Ranges!.Routes.AsSpan().SequenceEqual([route])).IsTrue();
    }
}
