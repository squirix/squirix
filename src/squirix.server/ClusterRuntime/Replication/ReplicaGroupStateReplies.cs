using System;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>The classification of follower replies posted to a <see cref="ReplicaGroupState" />.</summary>
internal static class ReplicaGroupStateReplies
{
    extension(ReplicaGroupState state)
    {
        /// <summary>Records a leader contact when no candidacy information is returned to the sender.</summary>
        /// <param name="leaderId">The leader that sent it, if known.</param>
        /// <param name="term">The durable term after the request.</param>
        internal void ObserveLeaderContact(string? leaderId, ulong term) => _ = state.RecordContactAndCheckCandidacy(leaderId, term);

        /// <summary>Records a follower reply to an append or heartbeat of this leader, as a contact or as an observed term.</summary>
        /// <param name="replicaIndex">The slot of the follower.</param>
        /// <param name="reply">The reply.</param>
        /// <param name="configuration">The voting entry that authorized the sending pipeline.</param>
        /// <param name="expectedLeaderTerm">The term of the sending pipeline, when supplied.</param>
        /// <remarks>
        /// Only an answer from the follower's log is a contact: accepted, a log mismatch the leader repairs, a log not ready yet, or a copy that
        /// is incomplete and awaits a state transfer, which is alive; its reply carries the durable term of the copy, and a higher term is
        /// observed like in any other reply. A refusal before the log (another topology, another membership) proves nothing, and its term is
        /// still observed. A contact never counts toward a commit or a read index confirmation. An accepted append, a log mismatch, or an
        /// incomplete copy also counts as a voter. A candidate additionally needs a ready log and active election and apply loops.
        /// </remarks>
        internal void RecordFollowerReply(int replicaIndex, in FollowerLogAppendResult reply, ReplicaVotingRecord? configuration = null, ulong? expectedLeaderTerm = null)
        {
            var ready = IsReadyLog(in reply);
            var voter = ready || string.Equals(reply.RefusalCode, FollowerLogRefusal.Incomplete, StringComparison.Ordinal);
            if (!voter && !string.Equals(reply.RefusalCode, FollowerLogRefusal.NotReady, StringComparison.Ordinal))
            {
                state.ObserveHigherTerm(reply.CurrentTerm);
                return;
            }

            // A log that is not ready refuses every ballot; an incomplete copy votes but never stands for election.
            _ = state.RecordFollowerContact(replicaIndex, reply.CurrentTerm, expectedLeaderTerm, configuration, voter ? ready && !reply.CampaignDeferred : null);
            return;

            // Only an accepted append or a log mismatch comes from a log that can stand for election.
            static bool IsReadyLog(in FollowerLogAppendResult reply)
            {
                return reply.Success || string.Equals(reply.RefusalCode, FollowerLogRefusal.LogMismatch, StringComparison.Ordinal);
            }
        }
    }
}
