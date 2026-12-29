using System.Collections.Generic;
using Squirix.Server.Attributes;
using Squirix.Server.Collections;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Leader append batch with identity, consistency, and commit positions.</summary>
/// <param name="Entries">Canonical replica log entries in log order.</param>
/// <param name="LeaderNodeId">Leader node identity.</param>
/// <param name="LeaderTerm">Leader term authorizing the append.</param>
/// <param name="PrevLogIndex">Index preceding the batch.</param>
/// <param name="PrevLogTerm">Term at the preceding index.</param>
/// <param name="LeaderCommitIndex">Leader commit index.</param>
[Immutable]
internal readonly record struct FollowerBatch(
    OneOrMany<FollowerLogEntry> Entries,
    string LeaderNodeId,
    ulong LeaderTerm,
    ulong PrevLogIndex,
    ulong PrevLogTerm,
    ulong LeaderCommitIndex)
{
    internal FollowerBatch(IReadOnlyList<FollowerLogEntry> entries, string leaderNodeId, ulong leaderTerm, ulong prevLogIndex, ulong prevLogTerm, ulong leaderCommitIndex)
        : this(FromEntries(entries), leaderNodeId, leaderTerm, prevLogIndex, prevLogTerm, leaderCommitIndex)
    {
    }

    internal ReplicaVotingRecord? EffectiveVoting { get; init; }

    private static OneOrMany<FollowerLogEntry> FromEntries(IReadOnlyList<FollowerLogEntry> entries) => entries.Count switch
    {
        0 => default,
        1 => new OneOrMany<FollowerLogEntry>(entries[0]),
        _ => new OneOrMany<FollowerLogEntry>(entries as FollowerLogEntry[] ?? [.. entries]),
    };
}
