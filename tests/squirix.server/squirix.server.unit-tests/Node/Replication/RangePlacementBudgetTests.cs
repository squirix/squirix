using System;
using System.Collections.Immutable;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks host admission with creating, draining and learner replicas charged at peak overlap.</summary>
public sealed class RangePlacementBudgetTests
{
    /// <summary>Authority loss alone cannot free physical memory or disk for another replica.</summary>
    [Test]
    public async Task ChargesSurvivePromotionAndRetirement()
    {
        var (state, budget, plan) = Create();
        var membership = state.Membership!;
        var ready = state.Groups!.MarkReady(new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1), membership, 4);
        var learner = new CatalogLearnerPlan(Guid.NewGuid(), plan.GroupId, "d", "c");
        var pending = ready.AssignLearner(learner, membership, 5);
        var blocked = Replace(budget, 3, budget.Hosts[3] with { Reserved = new RangePlacementResources(70, 0, 0, 0, 0) });
        _ = await Assert.That(blocked.FitsExisting(state with { Groups = pending })).IsFalse();
        var promoted = pending.RecordLearnerProof(new CatalogLearnerProof(plan.GroupId, learner.OperationId, 2, 3), membership, 6).RecordLearnerPromotion(
            new CatalogLearnerPromotion(plan.GroupId, learner.OperationId, 4, 2),
            membership,
            7);
        var active = state with { Groups = promoted, Revision = 7 };
        _ = await Assert.That(budget.FitsExisting(active)).IsTrue();
        var constrained = Replace(budget, 2, budget.Hosts[2] with { Reserved = new RangePlacementResources(60, 0, 0, 0, 0) });
        _ = await Assert.That(constrained.Allows(active, Plan())).IsFalse();
        var draining = RangeGroupLifecycle.Drain(active, plan.GroupId, 7, 8);
        var retired = RangeGroupLifecycle.Retire(draining, new RangeGroupLifecycleProof(state.ClusterId, plan.GroupId, 8, 4, 5, 2, 0, 0), 9);
        var disk = Replace(budget, 0, budget.Hosts[0] with { Reserved = new RangePlacementResources(0, 60, 0, 0, 0) });
        _ = await Assert.That(disk.FitsExisting(retired)).IsTrue();
        _ = await Assert.That(disk.Allows(retired, Plan())).IsFalse();
        _ = await Assert.That((budget with { GroupLimit = 1 }).Allows(retired, Plan())).IsTrue();
    }

    /// <summary>Peak use includes a compaction snapshot and an independent incoming repair.</summary>
    [Test]
    public async Task GrowthReservesCompactionAndRepair()
    {
        var (state, budget, _) = Create();
        var host = budget.Hosts[0] with { PerReplica = new RangePlacementResources(15, 15, 1, 1, 1), Reserved = new RangePlacementResources(41, 0, 0, 0, 0) };
        var constrained = Replace(budget, 0, host);
        _ = await Assert.That(constrained.FitsExisting(state)).IsTrue();
        _ = await Assert.That(constrained.Allows(state, Plan())).IsFalse();
        _ = await Assert.That(Replace(budget, 0, host with { Reserved = new RangePlacementResources(0, 41, 0, 0, 0) }).Allows(state, Plan())).IsFalse();
        _ = await Assert.That(Replace(budget, 0, host with { Reserved = new RangePlacementResources(40, 40, 0, 0, 0) }).Allows(state, Plan())).IsTrue();
    }

    /// <summary>Unknown resources, stale incarnation, duplicate hosts and loss of domain quorum all fail closed.</summary>
    [Test]
    public async Task InvalidPolicyCannotAuthorizePlacement()
    {
        var (state, budget, _) = Create();
        var host = budget.Hosts[1];
        var candidate = Plan();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(budget, static item => (item with { Version = 2 }).Validate());
        _ = await Assert.That((budget with { GroupLimit = 257 }).Allows(state, candidate)).IsFalse();
        _ = await Assert.That(Replace(budget, 1, host with { Host = "A" }).Allows(state, candidate)).IsFalse();
        _ = await Assert.That(Replace(budget, 1, host with { Domain = "A" }).Allows(state, candidate)).IsFalse();
        _ = await Assert.That(Replace(budget, 1, host with { Capacity = default }).Allows(state, candidate)).IsFalse();
        _ = await Assert.That(Replace(budget, 1, host with { Incarnation = Guid.NewGuid() }).Allows(state, candidate)).IsFalse();
        _ = await Assert.That(Replace(budget, 1, host with { Eligible = false }).Allows(state, candidate)).IsFalse();
        _ = await Assert.That(budget.Allows(state, candidate with { Voters = ["a", "a", "b"] })).IsFalse();
    }

    /// <summary>A learner cannot be ignored until promotion, or take an eligible voter's physical seat.</summary>
    [Test]
    public async Task LearnerAndOldVoterRemainCharged()
    {
        var (state, budget, existing) = Create();
        var ready = state.Groups!.MarkReady(new CatalogGroupProof(existing.GroupId, existing.OperationId, 2, 2, 1), state.Membership!, 4);
        state = state with { Groups = ready };
        var learner = new CatalogLearnerPlan(Guid.NewGuid(), existing.GroupId, "d", "c");
        _ = await Assert.That(budget.AllowsLearner(state, learner)).IsTrue();
        foreach (var i in new[] { 0, 1, 2, 3 })
        {
            var constrained = Replace(budget, i, budget.Hosts[i] with { Reserved = new RangePlacementResources(60, 0, 0, 0, 0) });
            _ = await Assert.That(constrained.FitsExisting(state)).IsTrue();
            _ = await Assert.That(constrained.AllowsLearner(state, learner)).IsFalse();
        }

        var invalid = Replace(budget, 3, budget.Hosts[3] with { Domain = "b" });
        _ = await Assert.That(invalid.AllowsLearner(state, learner)).IsFalse();
        state = state with { Groups = ready.AssignLearner(learner, state.Membership!, 5) };
        _ = await Assert.That(budget.AllowsLearner(state, learner)).IsFalse();
        foreach (var i in new[] { 2, 3 })
        {
            var limit = Replace(budget, i, budget.Hosts[i] with { ReplicaLimit = 1, LeaderLimit = 1 });
            var candidate = Plan() with { Voters = ["a", "b", budget.Hosts[i].NodeId] };
            _ = await Assert.That(limit.Allows(state, candidate)).IsFalse();
        }
    }

    /// <summary>Restored admission policy compares values and rejects incompatible placement evidence.</summary>
    [Test]
    public async Task RechecksLoadedPlacements()
    {
        var (state, budget, _) = Create();
        var copy = budget with { Hosts = [.. budget.Hosts] };
        _ = await Assert.That(copy.SameAs(budget)).IsTrue();
        _ = await Assert.That(copy.FitsExisting(state)).IsTrue();
        var stale = Replace(copy, 1, copy.Hosts[1] with { Incarnation = Guid.NewGuid() });
        _ = await Assert.That(stale.SameAs(budget)).IsFalse();
        _ = await Assert.That(stale.FitsExisting(state)).IsFalse();
        _ = await Assert.That((copy with { ReplicaCount = 5, MinimumSurvivors = 3 }).FitsExisting(state)).IsFalse();
        _ = await Assert.That(Replace(copy, 1, copy.Hosts[1] with { Domain = "a" }).FitsExisting(state)).IsFalse();
    }

    /// <summary>The strict 80 percent boundary is inclusive for refusal even with large byte counters.</summary>
    [Test]
    public async Task RecoveryReserveCannotBeSpent()
    {
        var (state, budget, _) = Create();
        var host = budget.Hosts[1];
        var candidate = Plan();
        RangePlacementResources[] denied =
        [
            new(60, 0, 0, 0, 0),
            new(0, 60, 0, 0, 0),
            new(0, 0, 81, 0, 0),
            new(0, 0, 0, 81, 0),
            new(0, 0, 0, 0, 81),
        ];
        foreach (var reserved in denied)
            _ = await Assert.That(Replace(budget, 1, host with { Reserved = reserved }).Allows(state, candidate)).IsFalse();

        var below = host with { Reserved = new RangePlacementResources(59, 59, 80, 80, 80) };
        _ = await Assert.That(Replace(budget, 1, below).Allows(state, candidate)).IsTrue();
        var large = host with { PerReplica = new RangePlacementResources(long.MaxValue, 1, 1, 1, 1), Capacity = new RangePlacementResources(long.MaxValue, 100, 100, 100, 100) };
        _ = await Assert.That(Replace(budget, 1, large).Allows(state, candidate)).IsFalse();
    }

    /// <summary>A pending creation already consumes capacity and planned leadership on its hosts.</summary>
    [Test]
    public async Task ReservesBeforeReadiness()
    {
        var (state, budget, existing) = Create();
        var candidate = Plan();
        _ = await Assert.That(budget.Allows(state, candidate)).IsTrue();
        _ = await Assert.That((budget with { GroupLimit = 1 }).Allows(state, candidate)).IsFalse();
        _ = await Assert.That((budget with { Hosts = budget.Hosts.RemoveAt(0) }).Allows(state, candidate)).IsFalse();
        _ = await Assert.That(budget.Allows(state, candidate with { GroupId = existing.GroupId })).IsFalse();
        _ = await Assert.That(budget.Allows(state, candidate with { OperationId = existing.OperationId })).IsFalse();
        var leader = budget.Hosts[0];
        var limited = Replace(budget, 0, leader with { LeaderLimit = 1 });
        _ = await Assert.That(limited.Allows(state, candidate)).IsFalse();
        _ = await Assert.That(limited.Allows(state, candidate with { PreferredLeader = "b" })).IsTrue();
        var ready = state.Groups!.MarkReady(new CatalogGroupProof(existing.GroupId, existing.OperationId, 2, 2, 1), state.Membership!, 4);
        var draining = RangeGroupLifecycle.Drain(state with { Groups = ready }, existing.GroupId, 5, 6);
        _ = await Assert.That((budget with { GroupLimit = 1 }).Allows(draining, candidate)).IsFalse();
        _ = await Assert.That(state.Groups.Placements.Length).IsEqualTo(1);
    }

    /// <summary>A preview reserves data replicas before replacing the catalog vote and never changes the checkpoint.</summary>
    /// <param name="replicas">The configured data replica count.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task RemovalPlansDataBeforeMetadata(int replicas)
    {
        var (state, manifest, request) = Removal(replicas);
        _ = await Assert.That(state.PreviewRemoval(request, manifest, out var steps)).IsEqualTo(CatalogRemovalRequest.Refusal.None);
        _ = await Assert.That(steps.Length).IsEqualTo(2);
        _ = await Assert.That(steps[0].GroupId).IsEqualTo(state.Groups!.Placements[0].Plan.GroupId);
        _ = await Assert.That(steps[1].GroupId).IsEqualTo(state.ClusterId);
        _ = await Assert.That(steps[0].OperationId).IsNotEqualTo(steps[1].OperationId);
        _ = await Assert.That(steps[0].CandidateNodeId).IsEqualTo(replicas == 3 ? "d" : "f");
        _ = await Assert.That(steps[1].CandidateNodeId).IsEqualTo("d");
        foreach (var step in steps)
            _ = await Assert.That(step.ReplacedNodeId).IsEqualTo("a");

        _ = await Assert.That(state.PreviewRemoval(request, manifest, out var retry)).IsEqualTo(CatalogRemovalRequest.Refusal.None);
        _ = await Assert.That(steps.AsSpan().SequenceEqual(retry.AsSpan())).IsTrue();
        _ = await Assert.That(state.Groups.Placements[0].Learner).IsNull();
        _ = await Assert.That(state.MetadataLearners.IsEmpty).IsTrue();
    }

    /// <summary>Wrong disk identity, a missing spare or an active learner must never produce a partial plan.</summary>
    [Test]
    public async Task RemovalRejectsUnsafeTargets()
    {
        var (state, manifest, request) = Removal();
        var stale = request with { Incarnation = Guid.NewGuid() };
        _ = await Assert.That(state.PreviewRemoval(stale, manifest, out var wrong)).IsEqualTo(CatalogRemovalRequest.Refusal.InvalidIdentity);
        _ = await Assert.That(wrong.IsEmpty).IsTrue();

        var metadata = state.Ranges!.Metadata;
        var budget = metadata.Budget!;
        var reduced = state with { Ranges = state.Ranges with { Metadata = metadata with { Budget = budget with { Hosts = budget.Hosts.RemoveAt(3) } } } };
        _ = await Assert.That(reduced.PreviewRemoval(request, manifest, out var unavailable)).IsEqualTo(CatalogRemovalRequest.Refusal.InsufficientDataCapacity);
        _ = await Assert.That(unavailable.IsEmpty).IsTrue();
        var edit = new RemoveNodeCommand(request, manifest);
        var refused = edit.Prepare(reduced, out var proposal);
        _ = await Assert.That(proposal).IsNull();
        _ = await Assert.That(refused?.Code).IsEqualTo(CommandCode.InsufficientDataCapacity);
        _ = await Assert.That(refused?.RemovalStatus?.Stage).IsEqualTo("Refused");
        _ = await Assert.That(refused?.Operation).IsNull();
        var founders = new CatalogMembership(state.ClusterId, 1, state.Membership!.Admissions.RemoveAt(3), true);
        var noSpare = reduced with { Membership = founders, Groups = new CatalogGroupDirectory([], founders, state.Revision) };
        _ = await Assert.That(edit.Prepare(noSpare, out _)?.Code).IsEqualTo(CommandCode.NoMetadataReplacement);
        var waiting = edit.Prepare(state with { Groups = null }, out _);
        _ = await Assert.That(waiting?.RemovalStatus?.Stage).IsEqualTo("Waiting");
        _ = await Assert.That(waiting?.Code).IsEqualTo(CommandCode.CatalogNotReady);

        var plan = new CatalogLearnerPlan(Guid.NewGuid(), state.Groups!.Placements[0].Plan.GroupId, "d", "b");
        var busy = state with { Groups = state.Groups.AssignLearner(plan, state.Membership, 6), Revision = 6 };
        _ = await Assert.That(busy.PreviewRemoval(request, manifest, out var conflict)).IsEqualTo(CatalogRemovalRequest.Refusal.PlacementBusy);
        _ = await Assert.That(conflict.IsEmpty).IsTrue();
    }

    /// <summary>A single free replica slot cannot replace two replicas at once.</summary>
    [Test]
    public async Task RemovalAccountsForEveryGroup()
    {
        var (state, manifest, request) = Removal();
        var budget = state.Ranges!.Metadata.Budget!;
        var limited = Replace(budget, 3, budget.Hosts[3] with { ReplicaLimit = 1, LeaderLimit = 1 });
        state = state with { Ranges = state.Ranges with { Metadata = state.Ranges.Metadata with { Budget = limited } } };
        _ = await Assert.That(state.PreviewRemoval(request, manifest, out _)).IsEqualTo(CatalogRemovalRequest.Refusal.None);

        var second = Plan();
        var groups = state.Groups!.Declare(second, state.Membership!, 6).MarkReady(
            new CatalogGroupProof(second.GroupId, second.OperationId, 2, 2, 1),
            state.Membership!,
            7);
        var both = state with { Groups = groups, Revision = 7 };
        _ = await Assert.That(both.PreviewRemoval(request, manifest, out var steps)).IsEqualTo(CatalogRemovalRequest.Refusal.InsufficientDataCapacity);
        _ = await Assert.That(steps.IsEmpty).IsTrue();

        var enough = both with { Ranges = both.Ranges with { Metadata = both.Ranges.Metadata with { Budget = budget } } };
        _ = await Assert.That(enough.PreviewRemoval(request, manifest, out var sequential)).IsEqualTo(CatalogRemovalRequest.Refusal.None);
        _ = await Assert.That(sequential.Length).IsEqualTo(3);
    }

    /// <summary>Replaying the log and installing snapshots must preserve one ordered evacuation across terms.</summary>
    /// <param name="replicas">The configured data replication factor.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task ResumesCommittedRemoval(int replicas)
    {
        var (state, manifest, request) = Removal(replicas);
        var genesis = new CatalogGenesisFile("a", request.Incarnation, manifest, new string('A', 64));
        var routes = RangeInitialPlacement.Create(state, 6, [state.Groups!.Placements[0].Plan.GroupId], [Guid.NewGuid()]);
        state = state with { Revision = 6, Ranges = state.Ranges! with { Revision = 6, Routes = routes } };
        var begin = new CatalogLogCommand(
            CatalogLogCommand.RangeVersion,
            state.ClusterId,
            0,
            0,
            CatalogOperation.BeginRemoval,
            null,
            null,
            null,
            Removal: new CatalogRemovalIntent(state.Revision, request));
        var stale = ReplayRemoval(state, genesis, begin with { Removal = new CatalogRemovalIntent(state.Revision - 1, request) });
        _ = await Assert.That(stale.Ranges!.Metadata.Removal).IsNull();
        var edit = new RemoveNodeCommand(request, manifest);
        var skipped = edit.Evaluate(stale);
        _ = await Assert.That(skipped.Code).IsEqualTo(CommandCode.RevisionChanged);
        _ = await Assert.That(skipped.RemovalStatus?.Stage).IsEqualTo("Waiting");
        _ = await Assert.That(skipped.Operation).IsNull();
        var accepted = ReplayRemoval(state, genesis, begin);
        await VerifyRemovalIdentityAsync(accepted, manifest, request);
        var premature = ReplayRemoval(accepted, genesis, begin with { Operation = CatalogOperation.FinishRemoval, Removal = new CatalogRemovalIntent(accepted.Revision, request) });
        _ = await Assert.That(premature.Membership!.Contains(request.NodeId)).IsTrue();
        var removal = accepted.Ranges!.Metadata.Removal!;
        _ = await Assert.That(removal.Request).IsEqualTo(request);
        _ = await Assert.That(removal.Revision).IsEqualTo(accepted.Revision);
        var retry = ReplayRemoval(accepted, genesis, begin);
        _ = await Assert.That(retry.PreviewRemoval(request, manifest, out var steps)).IsEqualTo(CatalogRemovalRequest.Refusal.None);
        _ = await Assert.That(steps.AsSpan().SequenceEqual(removal.Steps.AsSpan())).IsTrue();
        var next = retry.Ranges!.Metadata.Removal!.NextAssignment(retry)!;
        var early = next with { Operation = CatalogOperation.AssignMetadataLearner, Learner = steps[1] };
        var denied = ReplayRemoval(retry, genesis, early);
        _ = await Assert.That(denied.MetadataLearners.IsEmpty).IsTrue();
        var assigned = ReplayRemoval(denied, genesis, next);
        _ = await Assert.That(assigned.Groups!.Placements[0].Learner!.Plan).IsEqualTo(steps[0]);
        _ = await Assert.That(removal.NextAssignment(assigned)).IsNull();
        await PromoteBeforeMetadataAsync(assigned, genesis, next, early);
    }

    /// <summary>Terminal removal survives snapshots and reserves every identity even for a spare without votes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RetirementFencesOldVolume(CancellationToken token)
    {
        var (state, manifest, original) = Removal();
        var genesis = new CatalogGenesisFile("a", original.Incarnation, manifest, new string('A', 64));
        var routes = RangeInitialPlacement.Create(state, 6, [state.Groups!.Placements[0].Plan.GroupId], [Guid.NewGuid()]);
        state = state with { Revision = 6, Ranges = state.Ranges! with { Revision = 6, Routes = routes } };
        var admission = state.Membership!.FindAdmission("d")!;
        var request = original with { NodeId = "d", Incarnation = admission.Node.Incarnation };
        var intent = new CatalogRemovalIntent(state.Revision, request);
        var begin = new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.BeginRemoval, null, null, null, Removal: intent);
        var draining = ReplayRemoval(state, genesis, begin);
        var finish = draining.Ranges!.Metadata.Removal!.NextAssignment(draining)!;
        var stale = ReplayRemoval(draining, genesis, finish with { Removal = intent });
        _ = await Assert.That(stale.Membership!.Contains("d")).IsTrue();
        var retired = ReplayRemoval(stale, genesis, stale.Ranges!.Metadata.Removal!.NextAssignment(stale)!);
        var repeat = ReplayRemoval(retired, genesis, begin with { Removal = new CatalogRemovalIntent(retired.Revision, request) });
        _ = await Assert.That(repeat.PreviewRemoval(request, manifest, out _)).IsEqualTo(CatalogRemovalRequest.Refusal.None);
        _ = await Assert.That(repeat.Membership!.Retirements.Length).IsEqualTo(1);
        _ = await Assert.That(repeat.Ranges!.Metadata.Removal).IsNull();
        _ = await Assert.That(repeat.Ranges.Metadata.Budget!.ActiveHosts(repeat.Membership).Length).IsEqualTo(3);
        var query = new PageQuery { OperationKind = OperationKind.NodeRemoval, OperationId = request.OperationId };
        var accepted = ClusterOperationReader.Read(draining, query, token).Operations![0];
        _ = await Assert.That(accepted.Status).IsEqualTo(OperationState.Accepted);
        var lookup = new PageQuery { OperationKey = OperationKey.Decode(accepted.OperationRef) };
        var completed = ClusterOperationReader.Read(repeat, lookup, token).Operation!;
        _ = await Assert.That(completed.OperationRef).IsEqualTo(accepted.OperationRef);
        _ = await Assert.That(completed.Status).IsEqualTo(OperationState.Completed);
        _ = await Assert.That(completed.TerminalRevision).IsEqualTo(retired.Revision);
        _ = await Assert.That(completed.Incarnation).IsEqualTo(request.Incarnation);
        var edit = new RemoveNodeCommand(request, manifest);
        var retry = edit.Prepare(repeat, out var proposal);
        _ = await Assert.That(proposal).IsNull();
        _ = await Assert.That(retry?.Operation?.OperationRef).IsEqualTo(completed.OperationRef);
        _ = await Assert.That(retry?.CatalogRevision).IsEqualTo(repeat.Revision);
        _ = await Assert.That(retry?.RemovalStatus?.Revision).IsEqualTo(retired.Revision);
        var wrong = new RemoveNodeCommand(request with { Incarnation = Guid.NewGuid() }, manifest);
        _ = await Assert.That(wrong.Prepare(repeat, out _)?.Code).IsEqualTo(CommandCode.InvalidIdentity);
        var lost = repeat with { Revision = repeat.Revision + 1, Membership = state.Membership };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((repeat, lost), static pair => pair.repeat.ValidateSuccessor(pair.lost));
        await VerifyRejoinAsync(repeat, admission);
    }

    private static async Task VerifyRejoinAsync(CatalogCheckpoint state, CatalogAdmission old)
    {
        var members = state.Membership!;
        var replay = CatalogJoinRequest.ForRange(state.ClusterId, old.OperationId, old.Node, 3);
        _ = await Assert.That(members.FindReceipt(replay, old.Node.NodeId)).IsNull();
        _ = await Assert.That(members.FindNode(old.Node.NodeId)).IsNull();
        _ = await Assert.That(members.ApplyAdmission(replay, old.Node.NodeId, state.Revision + 1).Admission).IsNull();
        var fresh = new CatalogNodeIdentity("e", Guid.NewGuid(), new Uri("https://e.example:5100"), new Uri("https://e.example:6100"), new Uri("rediss://e.example:7100"));
        CatalogNodeIdentity[] reused =
        [
            fresh with { NodeId = old.Node.NodeId },
            fresh with { Incarnation = old.Node.Incarnation },
            fresh with { PeerAddress = old.Node.PeerAddress },
            fresh with { NativeAddress = old.Node.NativeAddress },
            fresh with { RespAddress = old.Node.RespAddress },
        ];
        foreach (var node in reused)
        {
            var request = replay with { Node = node, OperationId = Guid.NewGuid() };
            _ = await Assert.That(members.ApplyAdmission(request, node.NodeId, state.Revision + 1).Admission).IsNull();
        }

        var join = replay with { Node = fresh, OperationId = Guid.NewGuid() };
        var (updated, receipt) = members.ApplyAdmission(join, fresh.NodeId, state.Revision + 1);
        _ = await Assert.That(receipt).IsNotNull();
        _ = await Assert.That(updated.ApplyAdmission(join, fresh.NodeId, state.Revision + 2).Membership).IsSameReferenceAs(updated);
        _ = await Assert.That(updated.IsRetired(old.Node.NodeId)).IsTrue();
    }

    private static (CatalogCheckpoint State, RangePlacementBudget Budget, CatalogGroupPlan Plan) Create(int replicas = 3)
    {
        var cluster = Guid.NewGuid();
        var admissions = ImmutableArray.CreateBuilder<CatalogAdmission>();
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>();
        string[] ids = replicas == 3 ? ["a", "b", "c", "d"] : ["a", "b", "c", "d", "e", "f"];
        foreach (var id in ids)
        {
            var node = new CatalogNodeIdentity(
                id,
                Guid.NewGuid(),
                new Uri($"https://{id}.example:5100"),
                new Uri($"https://{id}.example:6100"),
                new Uri($"rediss://{id}.example:7100"));
            admissions.Add(
                new CatalogAdmission(
                    node,
                    string.Equals(id, ids[^1], StringComparison.Ordinal) ? Guid.NewGuid() : Guid.Empty,
                    string.Equals(id, ids[^1], StringComparison.Ordinal) ? 2UL : 1UL));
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

        var membership = new CatalogMembership(cluster, 2, admissions.ToImmutable(), true);
        var plan = Plan() with { Voters = [.. ids.AsSpan(0, replicas)] };
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var state = new CatalogCheckpoint(cluster, 5, membership)
        {
            Groups = new CatalogGroupDirectory([new CatalogGroupPlacement(plan, 3, null, 0)], membership, 5),
            Ranges = new RangeCatalogState(0, [], metadata),
        };
        return (state, new RangePlacementBudget(1, replicas, 256, 3, (replicas / 2) + 1, hosts.ToImmutable()), plan);
    }

    private static CatalogGroupPlan Plan() => new(Guid.NewGuid(), Guid.NewGuid(), "a", ["a", "b", "c"]);

    private static async Task VerifyRemovalIdentityAsync(CatalogCheckpoint state, GenesisManifest manifest, CatalogRemovalRequest request)
    {
        var other = request with { NodeId = "b", Incarnation = state.Membership!.FindNode("b")!.Incarnation };
        _ = await Assert.That(state.PreviewRemoval(other, manifest, out _)).IsEqualTo(CatalogRemovalRequest.Refusal.ConflictingOperation);
        var concurrent = request with { OperationId = Guid.NewGuid() };
        _ = await Assert.That(state.PreviewRemoval(concurrent, manifest, out _)).IsEqualTo(CatalogRemovalRequest.Refusal.PlacementBusy);
        var conflict = new RemoveNodeCommand(other, manifest).Prepare(state, out var proposal);
        _ = await Assert.That(proposal).IsNull();
        _ = await Assert.That(conflict?.Code).IsEqualTo(CommandCode.OperationConflict);
        _ = await Assert.That(conflict?.RemovalStatus?.Reason).IsEqualTo("ConflictingOperation");
        _ = await Assert.That(conflict?.Operation).IsNull();
        var busy = new RemoveNodeCommand(concurrent, manifest).Prepare(state, out _);
        _ = await Assert.That(busy?.Code).IsEqualTo(CommandCode.PlacementBusy);
        var ranges = state.Ranges!;
        var lost = state with { Revision = state.Revision + 1, Ranges = ranges with { Metadata = ranges.Metadata with { Removal = null } } };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((state, lost), static pair => pair.state.ValidateSuccessor(pair.lost));
    }

    private static async Task PromoteBeforeMetadataAsync(CatalogCheckpoint state, CatalogGenesisFile genesis, CatalogLogCommand data, CatalogLogCommand metadata)
    {
        var step = data.Learner!;
        var proof = new CatalogLearnerProof(step.GroupId, step.OperationId, 2, 3);
        var ready = ReplayRemoval(state, genesis, data with { Operation = CatalogOperation.LearnerReady, Learner = null, LearnerProof = proof });
        _ = await Assert.That(ready.Ranges!.Metadata.Removal!.NextAssignment(ready)).IsNull();
        var promotion = new CatalogLearnerPromotion(step.GroupId, step.OperationId, 4, 3);
        var moved = ReplayRemoval(ready, genesis, data with { Operation = CatalogOperation.LearnerPromoted, Learner = null, LearnerPromotion = promotion });
        _ = await Assert.That(moved.Ranges!.Metadata.Removal!.NextAssignment(moved)).IsEqualTo(metadata);
        var current = moved.Ranges.Metadata.Removal;
        var progress = new RemoveNodeCommand(current.Request, genesis.Manifest).Prepare(moved, out var proposal);
        _ = await Assert.That(proposal).IsNull();
        _ = await Assert.That(progress?.Operation?.Stage).IsEqualTo("Catalog");
        _ = await Assert.That(progress?.RemovalStatus?.RemainingGroups).IsEqualTo(1);
        var pending = ReplayRemoval(moved, genesis, metadata);
        _ = await Assert.That(CatalogMetadataLearners.Pending(pending.MetadataLearners)!.Plan).IsEqualTo(metadata.Learner);
    }

    private static CatalogCheckpoint ReplayRemoval(CatalogCheckpoint state, CatalogGenesisFile genesis, CatalogLogCommand command)
    {
        var positioned = command with { Index = state.Revision + 1, Term = state.Revision };
        var entry = new FollowerLogEntry(positioned.Index, positioned.Term, CatalogLogCodec.Encode(positioned));
        var applied = CatalogLogApply.Apply(state, genesis, in entry, true);
        var restored = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(applied));
        state.ValidateSuccessor(restored);
        return restored;
    }

    private static (CatalogCheckpoint State, GenesisManifest Manifest, CatalogRemovalRequest Request) Removal(int replicas = 3)
    {
        var (state, budget, plan) = Create(replicas);
        var members = state.Membership!;
        var ready = state.Groups!.MarkReady(new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1), members, 4);
        var ranges = state.Ranges! with { Metadata = state.Ranges.Metadata with { Budget = budget } };
        var first = members.FindNode("a")!;
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, state.ClusterId, [first, members.FindNode("b")!, members.FindNode("c")!])
        {
            PlacementBudget = budget,
            DataMembers = replicas == 3 ? [] : [members.FindNode("d")!, members.FindNode("e")!],
        };
        var request = new CatalogRemovalRequest(state.ClusterId, Guid.NewGuid(), first.NodeId, first.Incarnation);
        return (state with { Groups = ready, Ranges = ranges }, manifest, request);
    }

    private static RangePlacementBudget Replace(RangePlacementBudget budget, int index, RangePlacementBudgetHost host) => budget with { Hosts = budget.Hosts.SetItem(index, host) };
}
