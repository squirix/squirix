using System;
using System.Collections.Immutable;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using static Squirix.Server.Node.Services.RangeBatchScheduler;

namespace Squirix.Server.UnitTests.Node.Services;

internal static class RangeBatchSetup
{
    internal static Work Candidate(CatalogCheckpoint state, int source, int target)
    {
        var routes = state.Ranges!.Routes;
        var parent = routes[source];
        return new Work(
            new RangeTransferIdentity(state.ClusterId, Guid.NewGuid(), Guid.NewGuid(), parent, parent.Start, parent.End, routes[target].Owner, 1, 1, null, null),
            Phase.Fresh);
    }

    internal static CatalogCheckpoint Catalog()
    {
        var cluster = Guid.NewGuid();
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>();
        var members = ImmutableArray.CreateBuilder<CatalogAdmission>();
        foreach (var name in new[] { "a", "b", "c", "d", "e", "f" })
        {
            var node = new CatalogNodeIdentity(
                name,
                Guid.NewGuid(),
                new Uri($"https://{name}.example:5100"),
                new Uri($"https://{name}.example:6100"),
                new Uri($"rediss://{name}.example:7100"));
            members.Add(new CatalogAdmission(node, members.Count < 3 ? Guid.Empty : Guid.NewGuid(), members.Count < 3 ? 1UL : ulong.CreateChecked(members.Count)));
            hosts.Add(
                new RangePlacementBudgetHost(
                    name,
                    node.Incarnation,
                    name,
                    name,
                    true,
                    64,
                    32,
                    new RangePlacementResources(100, 100, 100, 100, 100),
                    default,
                    new RangePlacementResources(1, 1, 1, 1, 1)));
        }

        var membership = new CatalogMembership(cluster, 5, members.ToImmutable(), true);
        var groups = ImmutableArray.CreateBuilder<CatalogGroupPlacement>();
        var routes = ImmutableArray.CreateBuilder<RangeRoute>();
        for (var i = 0; i < 5; i++)
        {
            ImmutableArray<string> voters = i < 3 ? ["a", "b", "c"] : ["d", "e", "f"];
            var plan = new CatalogGroupPlan(Guid.NewGuid(), Guid.NewGuid(), voters[0], voters);
            var revision = ulong.CreateChecked(6 + (i * 2));
            groups.Add(new CatalogGroupPlacement(plan, revision, new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1), revision + 1));
            routes.Add(new RangeRoute(Guid.NewGuid(), ulong.CreateChecked(i), i == 4 ? RangeBoundaryCodec.EndOfSpace : ulong.CreateChecked(i + 1), plan.GroupId, 1));
        }

        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 4), [], [], [])
        {
            Budget = new RangePlacementBudget(1, 3, 256, 3, 2, hosts.ToImmutable()),
        };
        return new CatalogCheckpoint(cluster, 16, membership)
        {
            Groups = new CatalogGroupDirectory(groups.ToImmutable(), membership, 16),
            Ranges = new RangeCatalogState(16, routes.ToImmutable(), metadata),
        };
    }

    internal static CatalogCheckpoint Reserve(CatalogCheckpoint state, Work work)
    {
        var id = work.Identity;
        var successor = id.Parent with { Id = Guid.NewGuid(), Owner = id.Target, Epoch = 2 };
        var change = new RangeChange(id.Plan, id.Attempt, 1, 1, [id.Parent], [successor]);
        return RangeDecisionLedger.Apply(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change), state.Revision + 1, 3);
    }

    internal static Lease Take(RangeBatchScheduler scheduler, CatalogCheckpoint state, params Work[] candidates) =>
        scheduler.TryAcquire(state, candidates, "a", out var lease) ? lease : throw new InvalidOperationException("No permit.");
}
