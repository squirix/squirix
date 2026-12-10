using System;
using System.Runtime.InteropServices;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Bounds a parallel follower probe by time and by the number of answers that end it.</summary>
/// <param name="Timeout">Per-probe budget.</param>
/// <param name="AnswersNeeded">
/// The answers from a follower log (accepted or mismatching) after which the probes still pending are given up;
/// <see cref="int.MaxValue" /> awaits every probe.
/// </param>
/// <param name="Voting">Exact voter masks when the round may stop on a stable or joint quorum.</param>
/// <param name="AlreadyAnswered">Voting slots already counted before dispatch.</param>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly record struct ReplicaProbeBudget(
    TimeSpan Timeout,
    int AnswersNeeded,
    ReplicaVotingConfiguration? Voting = null,
    ulong AlreadyAnswered = 0)
{
    internal bool IsComplete(int answers, ulong voters) => Voting is { } voting ? voting.HasQuorum(voters) : answers >= AnswersNeeded;
}
