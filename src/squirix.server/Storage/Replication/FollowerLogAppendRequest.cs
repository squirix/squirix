using System;
using System.Runtime.InteropServices;
using Squirix.Server.Attributes;
using Squirix.Server.Collections;

namespace Squirix.Server.Storage.Replication;

/// <summary>An append request carried over the closed replication wire.</summary>
/// <param name="LeaderNodeId">The node identifier of the leader issuing the append.</param>
/// <param name="CurrentTerm">The leader's current term.</param>
/// <param name="PrevLogIndex">The index of the entry immediately preceding the batch.</param>
/// <param name="PrevLogTerm">The term of the entry at <paramref name="PrevLogIndex" />.</param>
/// <param name="LeaderCommitIndex">The leader's committed index.</param>
/// <param name="Entries">The ordered batch of entries to append.</param>
[Immutable]
internal readonly record struct FollowerLogAppendRequest(
    string LeaderNodeId,
    ulong CurrentTerm,
    ulong PrevLogIndex,
    ulong PrevLogTerm,
    ulong LeaderCommitIndex,
    OneOrMany<FollowerLogEntry> Entries)
{
    internal FollowerLogAppendRequest(
        string leaderNodeId,
        ulong currentTerm,
        ulong prevLogIndex,
        ulong prevLogTerm,
        ulong leaderCommitIndex,
        ReadOnlyMemory<FollowerLogEntry> entries)
        : this(leaderNodeId, currentTerm, prevLogIndex, prevLogTerm, leaderCommitIndex, FromMemory(entries))
    {
    }

    internal ReplicaVotingRecord? EffectiveVoting { get; init; }

    private static OneOrMany<FollowerLogEntry> FromMemory(ReadOnlyMemory<FollowerLogEntry> entries) => entries.Length switch
    {
        0 => default,
        1 => new OneOrMany<FollowerLogEntry>(entries.Span[0]),
        _ when MemoryMarshal.TryGetArray(entries, out var segment) && segment.Array is { } array && array.Length == entries.Length =>
            new OneOrMany<FollowerLogEntry>(array),
        _ => new OneOrMany<FollowerLogEntry>(entries.ToArray()),
    };
}
