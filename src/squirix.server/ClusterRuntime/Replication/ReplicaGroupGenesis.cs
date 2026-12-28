using System;
using System.Collections.Immutable;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Collections;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Seeds the initial voting configuration authorized for a group before its participants can campaign.</summary>
internal static class ReplicaGroupGenesis
{
    internal static async Task SeedAsync(FollowerLog log, ImmutableArray<string> voters, string proposedLeader, CancellationToken cancellationToken)
    {
        var status = await log.GetStatusAsync(cancellationToken).ConfigureAwait(false);
        if (status.VotingConfiguration is { } existing)
        {
            if (existing.Index == 1 && (existing.Term != 1 || existing.IsJoint || !existing.Members.AsSpan().SequenceEqual(voters.AsSpan())))
                throw new InvalidDataException("Initial voter configuration differs from the authorized group.");

            return;
        }

        if (status.LastLogIndex != 0 || status.CurrentTerm > 1 || status.MemberState == GroupMemberState.Incomplete)
            throw new InvalidDataException("Replica group cannot acquire a new initial configuration on an existing log.");

        if (status.MemberState == GroupMemberState.Unseeded)
            await log.CompleteBootstrapAsync(cancellationToken).ConfigureAwait(false);

        await AppendInitialAsync(log, voters, proposedLeader, cancellationToken).ConfigureAwait(false);
    }

    private static async Task AppendInitialAsync(FollowerLog log, ImmutableArray<string> voters, string proposedLeader, CancellationToken cancellationToken)
    {
        var voting = ReplicaVotingConfiguration.Stable(voters.Length);
        var configuration = new ReplicaVotingRecord(1, 1, voters, in voting);
        var bytes = ReplicaVotingRecordCodec.Encode(configuration);
        var entry = new FollowerLogEntry(1, 1, bytes);
        var request = new FollowerLogAppendRequest(proposedLeader, 1, 0, 0, 0, new OneOrMany<FollowerLogEntry>(entry));
        var appended = await log.AppendAsync(request, cancellationToken).ConfigureAwait(false);
        if (!appended.Success)
            throw new InvalidDataException("Replica group refused its authorized initial voting configuration.");
    }
}
