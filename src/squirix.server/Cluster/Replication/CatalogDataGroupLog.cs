using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Seeds the initial configuration authorized by the catalog before participants can campaign.</summary>
internal static class CatalogDataGroupLog
{
    internal static async Task SeedAsync(FollowerLog log, CatalogGroupPlan plan, CancellationToken cancellationToken)
    {
        var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        if (status.VotingConfiguration != null)
            return;

        if (status.LastLogIndex != 0 || status.CurrentTerm > 1 || status.MemberState == GroupMemberState.Incomplete)
            throw new InvalidDataException("Data group cannot acquire a new initial configuration on an existing log.");

        if (status.MemberState == GroupMemberState.Unseeded)
            await log.CompleteBootstrapAsync(cancellationToken).ConfigureAwait(false);

        await AppendInitialAsync(log, plan, cancellationToken).ConfigureAwait(false);
    }

    private static async Task AppendInitialAsync(FollowerLog log, CatalogGroupPlan plan, CancellationToken cancellationToken)
    {
        var voting = ReplicaVotingConfiguration.Stable(plan.Voters.Length);
        var configuration = new ReplicaVotingRecord(1, 1, plan.Voters, in voting);
        var bytes = ReplicaVotingRecordCodec.Encode(configuration);
        var initial = new FollowerLogAppendRequest(plan.PreferredLeader, 1, 0, 0, 0, new[] { new FollowerLogEntry(1, 1, bytes) });
        var appended = await log.AppendAsync(initial, cancellationToken).ConfigureAwait(false);
        if (!appended.Success)
            throw new InvalidDataException("Data group refused its catalog-authorized initial configuration.");
    }
}
