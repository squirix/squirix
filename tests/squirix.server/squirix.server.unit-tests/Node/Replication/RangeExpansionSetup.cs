using System;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Builds a founding map and checks every catalog transition through the durable checkpoint codec.</summary>
internal static class RangeExpansionSetup
{
    internal static CatalogCheckpoint Apply(CatalogCheckpoint before, RangeCatalogCommand command)
    {
        var next = RangeDecisionLedger.Apply(before, command, before.Revision + 1, 3);
        if (next.Revision != before.Revision + 1)
            throw new InvalidDataException($"Unexpected refusal of {command.Action} at {before.Revision}.");

        var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
        before.ValidateSuccessor(recovered);
        return recovered;
    }

    internal static RangeCatalogCommand Combined(CatalogCheckpoint state)
    {
        var expansion = state.Ranges!.Metadata.Expansion!;
        var split = expansion.Split(state)!;
        return split with { Change = expansion.Combine(state, split.Change!) };
    }

    internal static CatalogCheckpoint Create(out CatalogGroupPlan target)
    {
        var nodes = new[] { Node("alpha", 1), Node("bravo", 2), Node("charlie", 3) };
        var budget = new RangePlacementBudget(1, 3, 8, 3, 2, [Host(nodes[0]), Host(nodes[1]), Host(nodes[2])]);
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, Id(10), [.. nodes])
        {
            PlacementBudget = budget,
            InitialGroups = 3,
        }.Canonicalize();
        var membership = CatalogMembership.Bootstrap(manifest, 1);
        var founders = RangeGroupAllocation.CreatePlans(manifest);
        target = RangeGroupAllocation.CreateOnline(manifest.ClusterId, Id(11), "alpha", founders[0].Voters);
        var placements = ImmutableArray.CreateBuilder<CatalogGroupPlacement>(4);
        ulong revision = 2;
        foreach (var plan in founders.Add(target))
        {
            var proof = new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1);
            placements.Add(new CatalogGroupPlacement(plan, revision, proof, revision + 1));
            revision += 2;
        }

        var policy = new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1)
        {
            Execution = new RangePlacementExecution(false, false, true, true, false),
        };
        var metadata = new RangeCatalogMetadata(policy, [], [], [])
        {
            NamespaceQuota = RangeNamespaceQuota.From(manifest),
            Budget = budget,
        };
        var state = new CatalogCheckpoint(manifest.ClusterId, revision, membership)
        {
            Groups = new CatalogGroupDirectory(placements.MoveToImmutable(), membership, revision),
            Ranges = new RangeCatalogState(0, [], metadata),
        };
        return Apply(
            state,
            new RangeCatalogCommand(
                RangeCatalogAction.Initial,
                revision,
                Owners: [founders[0].GroupId, founders[1].GroupId, founders[2].GroupId],
                Ids:
                [
                    RangeGroupAllocation.InitialRangeId(manifest.ClusterId, 0),
                    RangeGroupAllocation.InitialRangeId(manifest.ClusterId, 1),
                    RangeGroupAllocation.InitialRangeId(manifest.ClusterId, 2),
                ]));
    }

    internal static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    internal static CatalogCheckpoint ParallelPlan()
    {
        var state = Create(out var target);
        var policy = state.Ranges!.Metadata.Policy with { Concurrency = 4 };
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: policy));
        return Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
    }

    internal static void Reject(CatalogCheckpoint state, RangeCatalogCommand command)
    {
        var before = CatalogCheckpointStore.Pack(state);
        var after = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 3);
        if (!before.AsSpan().SequenceEqual(CatalogCheckpointStore.Pack(after)))
            throw new InvalidDataException($"Unexpected acceptance of {command.Action} at {state.Revision}.");
    }

    private static RangePlacementBudgetHost Host(CatalogNodeIdentity node) => new(
        node.NodeId,
        node.Incarnation,
        node.NodeId,
        node.NodeId,
        true,
        64,
        32,
        new RangePlacementResources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
        default,
        new RangePlacementResources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000));

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6100"),
        new Uri($"rediss://{name}.example:7100"));
}
