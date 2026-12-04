using System;
using System.Collections.Generic;
using System.Collections.Immutable;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Plans a new primary group for an admitted node with existing voters from ready groups.</summary>
internal static class CatalogExpansionPlacement
{
    internal static CatalogGroupPlan? FindNext(CatalogCheckpoint catalog, int replicaCount)
    {
        if (catalog is not { Membership: { } membership, Groups: { } groups, Slots: not null })
            return null;

        foreach (var admitted in membership.Admissions)
        {
            var candidate = admitted.Node.NodeId;
            if (admitted.OperationId == Guid.Empty || groups.FindPlan(CatalogInitialPlacement.GroupIdFor(catalog.ClusterId, candidate)) != null)
                continue;

            var peers = EligiblePeers(membership, groups, candidate);
            if (peers.Count >= replicaCount - 1)
                return CreatePlan(catalog.ClusterId, candidate, replicaCount, peers);
        }

        return null;
    }

    internal static CatalogLearnerPlan? FindLearner(CatalogCheckpoint catalog)
    {
        if (catalog is not { Membership: { } membership, Groups: { } groups, Slots: { } slots })
            return null;

        foreach (var admitted in membership.Admissions)
        {
            var candidate = admitted.Node.NodeId;
            if (admitted.OperationId == Guid.Empty || HasLearner(groups, candidate))
                continue;

            foreach (var range in slots.Ranges)
            {
                var placement = groups.FindPlacement(range.GroupId);
                if (placement is not { Proof: not null, Learner: null } || placement.Plan.Voters.AsSpan().Contains(candidate))
                    continue;

                var plan = placement.Plan;
                var replace = string.Equals(plan.Voters[^1], plan.PreferredLeader, StringComparison.Ordinal) ? plan.Voters[^2] : plan.Voters[^1];
                return new CatalogLearnerPlan(admitted.OperationId, plan.GroupId, candidate, replace);
            }
        }

        return null;
    }

    private static bool HasLearner(CatalogGroupDirectory groups, string candidate)
    {
        foreach (var placement in groups.Placements)
        {
            if (string.Equals(placement.Learner?.Plan.CandidateNodeId, candidate, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    private static List<(string Id, int Assignments)> EligiblePeers(CatalogMembership membership, CatalogGroupDirectory groups, string candidate)
    {
        var peers = new List<(string Id, int Assignments)>();
        foreach (var admission in membership.Admissions)
        {
            var id = admission.Node.NodeId;
            if (!string.Equals(id, candidate, StringComparison.Ordinal) && CountAssignments(groups, id) is { } assignments)
                peers.Add((id, assignments));
        }

        peers.Sort(static (left, right) => left.Assignments == right.Assignments
            ? string.CompareOrdinal(left.Id, right.Id)
            : left.Assignments.CompareTo(right.Assignments));
        return peers;
    }

    private static int? CountAssignments(CatalogGroupDirectory groups, string member)
    {
        var assignments = 0;
        var ready = false;
        foreach (var placement in groups.Placements)
        {
            if (!placement.Plan.Voters.AsSpan().Contains(member))
                continue;

            assignments++;
            ready |= placement.Proof != null;
        }

        return ready ? assignments : null;
    }

    private static CatalogGroupPlan CreatePlan(Guid cluster, string preferred, int replicaCount, List<(string Id, int Assignments)> peers)
    {
        var voters = ImmutableArray.CreateBuilder<string>(replicaCount);
        voters.Add(preferred);
        for (var i = 0; i < replicaCount - 1; i++)
            voters.Add(peers[i].Id);

        return CatalogInitialPlacement.CreatePlan(cluster, preferred, voters.MoveToImmutable());
    }
}
