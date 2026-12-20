using System;
using System.Collections.Immutable;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.Node.Services.RangeBatchScheduler;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Permits for concurrent steps are independent of Raft authority.</summary>
public sealed class RangeBatchSchedulerTests
{
    /// <summary>A blocked sender cannot consume the next group's permit or release somebody else's work.</summary>
    [Test]
    public async Task ReverseAndIndependentPermitsSurviveStalledSender()
    {
        var state = Catalog();
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var scheduler = new RangeBatchScheduler(clock, 4);
        for (int i = 0; i < 3; i++)
        {
            clock.Advance(TimeSpan.FromSeconds(1));
            scheduler.Observe(true, HandoffPressure.None);
        }

        var first = Candidate(state, 0, 1);
        using var stalled = Take(scheduler, state, first);
        _ = await Assert.That(stalled.MayReuseLocal).IsTrue();
        var conflict = Candidate(state, 0, 2);
        _ = await Assert.That(scheduler.TryAcquire(state, [conflict], "a", out _)).IsFalse();
        using var reverse = Take(scheduler, state, Candidate(state, 1, 0));
        using var shared = Take(scheduler, state, Candidate(state, 2, 1));
        using var independent = Take(scheduler, state, Candidate(state, 3, 4));
        _ = await Assert.That(independent.MayReuseLocal).IsFalse();
        var last = Candidate(state, 4, 3);
        _ = await Assert.That(scheduler.TryAcquire(state, [last], "a", out _)).IsFalse();
        reverse.Dispose();
        using var replacement = Take(scheduler, state, last);
        reverse.Dispose();
        _ = await Assert.That(scheduler.TryAcquire(state, [reverse.Work], "a", out _)).IsFalse();
        _ = await Assert.That(scheduler.TryAcquire(state, [first], "a", out _)).IsFalse();
    }

    /// <summary>Default concurrency is one. Pressure pauses new work, while a frozen generation can still drain.</summary>
    [Test]
    public async Task DefaultIsSerialAndDrainsOnlyExactPendingReservations()
    {
        var state = Catalog();
        var scheduler = new RangeBatchScheduler(TimeProvider.System);
        var first = Candidate(state, 0, 1);
        var second = Candidate(state, 1, 0);
        using (Take(scheduler, state, first))
            _ = await Assert.That(scheduler.TryAcquire(state, [second], "a", out _)).IsFalse();

        scheduler.Observe(false, HandoffPressure.Foreground);
        _ = await Assert.That(scheduler.TryAcquire(state, [first], "a", out _)).IsFalse();
        var frozen = first with { Phase = Phase.Frozen };
        _ = await Assert.That(scheduler.TryAcquire(state, [frozen], "a", out _)).IsFalse();
        var reserved = Reserve(state, first);
        using var drain = Take(scheduler, reserved, frozen);
        _ = await Assert.That(drain.AllowPrecopy).IsFalse();
        _ = await Assert.That(drain.KeyBudget).IsLessThan(64);
    }

    /// <summary>Rotating the drain cursor prevents a repeated refusal starving other pending work.</summary>
    [Test]
    public async Task RefusalsRotateAcrossPendingReservations()
    {
        var state = Catalog();
        var scheduler = new RangeBatchScheduler(TimeProvider.System);
        var first = Candidate(state, 0, 1);
        var second = Candidate(state, 1, 0);
        state = Reserve(Reserve(state, first), second);
        Work[] pending = [first with { Phase = Phase.Frozen }, second with { Phase = Phase.Frozen }];
        for (int i = 0; i < 8; i++)
        {
            using var next = Take(scheduler, state, pending);
            _ = await Assert.That(next.Work).IsEqualTo(pending[i % 2]);
            scheduler.Observe(false, HandoffPressure.Quorum);
        }
    }

    private static Lease Take(RangeBatchScheduler scheduler, CatalogCheckpoint state, params Work[] candidates) =>
        scheduler.TryAcquire(state, candidates, "a", out var lease) ? lease : throw new InvalidOperationException("No permit.");

    private static Work Candidate(CatalogCheckpoint state, int source, int target)
    {
        var routes = state.Ranges!.Routes;
        var parent = routes[source];
        return new Work(new(state.ClusterId, Guid.NewGuid(), Guid.NewGuid(), parent, parent.Start, parent.End,
            routes[target].Owner, 1, 1, null, null), Phase.Fresh);
    }

    private static CatalogCheckpoint Reserve(CatalogCheckpoint state, Work work)
    {
        var id = work.Identity;
        var successor = id.Parent with { Id = Guid.NewGuid(), Owner = id.Target, Epoch = 2 };
        var change = new RangeChange(id.Plan, id.Attempt, 1, 1, [id.Parent], [successor]);
        return RangeDecisionLedger.Apply(state, new(RangeCatalogAction.Reserve, state.Revision, change), state.Revision + 1, 3);
    }

    private static CatalogCheckpoint Catalog()
    {
        var cluster = Guid.NewGuid();
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>();
        var members = ImmutableArray.CreateBuilder<CatalogAdmission>();
        foreach (var name in new[] { "a", "b", "c", "d", "e", "f" })
        {
            var node = new CatalogNodeIdentity(name, Guid.NewGuid(), new Uri($"https://{name}.example:5100"),
                new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
            members.Add(new(node, members.Count < 3 ? Guid.Empty : Guid.NewGuid(), members.Count < 3 ? 1UL : (ulong)members.Count));
            hosts.Add(new(name, node.Incarnation, name, name, true, 64, 32, new(100, 100, 100, 100, 100), default, new(1, 1, 1, 1, 1)));
        }

        var membership = new CatalogMembership(cluster, 5, members.ToImmutable(), rangeFormat: true);
        var groups = ImmutableArray.CreateBuilder<CatalogGroupPlacement>();
        var routes = ImmutableArray.CreateBuilder<RangeRoute>();
        for (int i = 0; i < 5; i++)
        {
            ImmutableArray<string> voters = i < 3 ? ["a", "b", "c"] : ["d", "e", "f"];
            var plan = new CatalogGroupPlan(Guid.NewGuid(), Guid.NewGuid(), voters[0], voters);
            ulong revision = (ulong)(6 + (i * 2));
            groups.Add(new(plan, revision, new(plan.GroupId, plan.OperationId, 2, 2, 1), revision + 1));
            routes.Add(new(Guid.NewGuid(), (ulong)i, i == 4 ? RangeBoundaryCodec.EndOfSpace : (ulong)(i + 1), plan.GroupId, 1));
        }

        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 4), [], [], [])
        {
            Budget = new RangePlacementBudget(1, 3, 256, 3, 2, hosts.ToImmutable()),
        };
        return new CatalogCheckpoint(cluster, 16, null, membership)
        {
            Groups = new CatalogGroupDirectory(groups.ToImmutable(), membership, 16),
            Ranges = new RangeCatalogState(16, routes.ToImmutable(), metadata),
        };
    }
}
