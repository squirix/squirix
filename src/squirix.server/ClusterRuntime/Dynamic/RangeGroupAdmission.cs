using System.Collections.Immutable;
using System.IO;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Projects the whole initial assignment before permitting the first durable intent.</summary>
internal static class RangeGroupAdmission
{
    internal static bool Allows(CatalogCheckpoint state, CatalogGroupPlan plan)
    {
        if (state.Ranges?.Metadata.Budget is not { } budget || !budget.Allows(state, plan))
            return false;

        var expected = RangeGroupAllocation.CreateOnline(state.ClusterId, plan.OperationId, plan.PreferredLeader, plan.Voters);
        return expected.Matches(plan);
    }

    internal static ImmutableArray<CatalogGroupPlan> Initial(GenesisManifest manifest)
    {
        if (manifest.Version != GenesisManifest.RangeVersion || manifest.PlacementBudget is not { } budget)
            throw new InvalidDataException("A range cluster needs an explicit placement budget.");

        var plans = RangeGroupAllocation.CreatePlans(manifest, manifest.InitialGroups);
        var membership = CatalogMembership.Bootstrap(manifest, 1);
        var state = new CatalogCheckpoint(manifest.ClusterId, 1, membership);
        var directory = new CatalogGroupDirectory([], membership, 1);
        foreach (var plan in plans)
        {
            if (!budget.Allows(state, plan))
                throw new InvalidDataException("Initial group layout exceeds placement limits.");

            var index = state.Revision + 1;
            directory = directory.Declare(plan, membership, index);
            state = state with { Revision = index, Groups = directory };
        }

        return plans;
    }

    internal static bool MatchesInitial(GenesisManifest manifest, CatalogLogCommand command)
    {
        var plans = RangeGroupAllocation.CreatePlans(manifest, manifest.InitialGroups);
        if (command.Plan is { } plan)
        {
            foreach (var expected in plans)
            {
                if (expected.Matches(plan))
                    return true;
            }

            return false;
        }

        if (command.Range is not { Action: RangeCatalogAction.Initial } initial || initial.Owners.Length != plans.Length)
            return false;

        for (var i = 0; i < plans.Length; i++)
        {
            if (initial.Owners[i] != plans[i].GroupId || initial.Ids[i] != RangeGroupAllocation.InitialRangeId(manifest.ClusterId, i))
                return false;
        }

        return true;
    }

    internal static void RequireAgreement(GenesisManifest manifest, CatalogCheckpoint checkpoint)
    {
        if (checkpoint.MetadataVoting is { } voting)
        {
            if (voting.StableCount != manifest.Voters.Length)
                throw new InvalidDataException("The checkpoint changed the metadata voter count.");
        }
        else if (checkpoint.Membership is { } membership)
        {
            foreach (var voter in manifest.Voters)
            {
                if (membership.IsRetired(voter.NodeId))
                    throw new InvalidDataException("A founding voter was retired without metadata replacement.");
            }
        }

        if (checkpoint.Ranges == null && manifest.Version == GenesisManifest.CurrentVersion)
            return;

        if (manifest.Version != GenesisManifest.RangeVersion || manifest.PlacementBudget is not { } expected ||
            checkpoint.Ranges?.Metadata.Evaluations.IsDefault == manifest.EnablePlacementEvaluations ||
            checkpoint.Ranges?.Metadata.Transfers.IsDefault == manifest.EnableLeadershipTransfers ||
            checkpoint.Ranges?.Metadata.NamespaceQuota != RangeNamespaceQuota.From(manifest) || checkpoint.Ranges.Metadata.Budget is not { } actual || !actual.Extends(expected, 0))
            throw new InvalidDataException("Range checkpoint format or placement budget differs from authorized genesis.");
    }
}
