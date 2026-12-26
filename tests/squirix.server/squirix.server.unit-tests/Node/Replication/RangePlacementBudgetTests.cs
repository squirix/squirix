using System;
using System.Collections.Immutable;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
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

    /// <summary>AR34: peak use includes a compaction snapshot and an independent incoming repair.</summary>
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

    private static (CatalogCheckpoint State, RangePlacementBudget Budget, CatalogGroupPlan Plan) Create()
    {
        var cluster = Guid.NewGuid();
        var admissions = ImmutableArray.CreateBuilder<CatalogAdmission>();
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>();
        foreach (var id in new[] { "a", "b", "c", "d" })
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
                    string.Equals(id, "d", StringComparison.Ordinal) ? Guid.NewGuid() : Guid.Empty,
                    string.Equals(id, "d", StringComparison.Ordinal) ? 2UL : 1UL));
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
        var plan = Plan();
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []);
        var state = new CatalogCheckpoint(cluster, 5, membership)
        {
            Groups = new CatalogGroupDirectory([new CatalogGroupPlacement(plan, 3, null, 0)], membership, 5),
            Ranges = new RangeCatalogState(0, [], metadata),
        };
        return (state, new RangePlacementBudget(1, 3, 256, 3, 2, hosts.ToImmutable()), plan);
    }

    private static CatalogGroupPlan Plan() => new(Guid.NewGuid(), Guid.NewGuid(), "a", ["a", "b", "c"]);

    private static RangePlacementBudget Replace(RangePlacementBudget budget, int index, RangePlacementBudgetHost host) => budget with { Hosts = budget.Hosts.SetItem(index, host) };
}
