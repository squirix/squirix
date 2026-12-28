using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Catalog authorization to create exactly one durable data group.</summary>
/// <param name="OperationId">The stable placement request identity.</param>
/// <param name="GroupId">The stable group identity.</param>
/// <param name="PreferredLeader">The preferred leader among the initial voters.</param>
/// <param name="Voters">The initial voter identities in their configured slot order.</param>
[Immutable]
internal sealed record CatalogGroupPlan(Guid OperationId, Guid GroupId, string PreferredLeader, ImmutableArray<string> Voters)
{
    internal string StorageId => GroupId.ToString("N");

    internal bool IsValid(CatalogMembership membership)
    {
        if (OperationId == Guid.Empty || GroupId == Guid.Empty || Voters.IsDefault || Voters.Length is < 3 or > TopologyConstraints.MaxReplicaCount)
            return false;

        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var voter in Voters)
        {
            if (string.IsNullOrEmpty(voter) || !membership.WasAdmitted(voter) || !seen.Add(voter))
                return false;
        }

        return seen.Contains(PreferredLeader);
    }

    internal bool Matches(CatalogGroupPlan other) => OperationId == other.OperationId && GroupId == other.GroupId &&
                                                     string.Equals(PreferredLeader, other.PreferredLeader, StringComparison.Ordinal) &&
                                                     Voters.AsSpan().SequenceEqual(other.Voters.AsSpan());
}
