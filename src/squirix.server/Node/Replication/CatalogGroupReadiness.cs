using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Replication;

/// <summary>Observes readiness from the catalog-authorized data group's durable log.</summary>
internal static class CatalogGroupReadiness
{
    internal static async Task<CatalogGroupProof?> ObserveAsync(
        CatalogGroupPlan plan, IFollowerLog log, ulong electedTerm, CancellationToken cancellationToken)
    {
        if (electedTerm < 2 || !string.Equals(log.GroupId, plan.StorageId, StringComparison.Ordinal))
            return null;

        var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        if (!HoldsInitialConfiguration(plan, electedTerm, in status))
            return null;

        var committedTerm = await log.GetTermAtAsync(status.CommitIndex, cancellationToken).ConfigureAwait(false);
        return committedTerm == electedTerm
            ? new CatalogGroupProof(plan.GroupId, plan.OperationId, electedTerm, status.CommitIndex, status.VotingConfiguration!.Index)
            : null;
    }

    private static bool HoldsInitialConfiguration(CatalogGroupPlan plan, ulong electedTerm, in FollowerLogStatus status) =>
        status.CurrentTerm == electedTerm && status is { MemberState: GroupMemberState.Complete, Readiness: FollowerLogReadiness.Ready } &&
        status.VotingConfiguration is { IsJoint: false } config && config.Index <= status.CommitIndex &&
        config.Members.AsSpan().SequenceEqual(plan.Voters.AsSpan()) && config.Voting == ReplicaVotingConfiguration.Stable(plan.Voters.Length);
}
