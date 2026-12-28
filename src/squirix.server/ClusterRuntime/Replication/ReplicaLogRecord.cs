using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Canonical domain form of one replicated log entry.</summary>
/// <param name="LogIndex">The one-based log index of the entry.</param>
/// <param name="Term">The term in which the leader created the entry.</param>
/// <param name="OperationId">Client operation identifier for idempotent retries.</param>
/// <param name="OperationScope">Operation scope distinguishing user mutations from expirations.</param>
/// <param name="OperationFingerprint">Operation identity fingerprint.</param>
/// <param name="RecordKind">Canonical kebab-case record kind stored in the replica log.</param>
/// <param name="CacheName">Target cache name.</param>
/// <param name="KeyPayload">Target key bytes.</param>
/// <param name="MutationKind">Canonical kebab-case mutation kind used by the follower applier.</param>
/// <param name="MutationPayload">
/// The entry the record writes, in the durable entry encoding that keeps its version and tags, when the effect is an upsert; empty
/// when the effect is a delete or leaves memory unchanged.
/// </param>
/// <param name="OutcomePayload">
/// The outcome the leader decided at prepare time: the applied flag and, for a remove, the removed entry. It is the one outcome the
/// client, the group idempotency state and every recovery of the record report, and the effect of the record must agree with it.
/// </param>
/// <param name="ExpiresUtcTicks">
/// The absolute UTC deadline in ticks of the entry an upserting record writes, pinned by the leader at prepare time and applied
/// verbatim; zero when the written entry never expires and for records that write nothing.
/// </param>
/// <param name="DecidedUtcTicks">The leader time of the decision, in UTC ticks; no applier reads it, a restarting owner ages the outcomes it rebuilds from the log by it.</param>
/// <param name="ResolvedUtcTicks">Resolution time expressed as UTC ticks.</param>
/// <remarks>
/// <see cref="ReplicaLogCodec" /> encodes it to the canonical bytes stored in follower logs, so owner,
/// follower log, and follower applier observe identical bytes. The leader sends those bytes as they are and the follower stores them as received;
/// the record is decoded only by the applier and the recovery paths.
/// </remarks>
[Immutable]
internal readonly record struct ReplicaLogRecord(
    ulong LogIndex,
    ulong Term,
    string OperationId,
    string OperationScope,
    ReadOnlyMemory<byte> OperationFingerprint,
    string RecordKind,
    string CacheName,
    ReadOnlyMemory<byte> KeyPayload,
    string MutationKind,
    ReadOnlyMemory<byte> MutationPayload,
    ReadOnlyMemory<byte> OutcomePayload,
    long ExpiresUtcTicks,
    long DecidedUtcTicks,
    long ResolvedUtcTicks)
{
    /// <summary>Gets the key in this cache evicted by this write, selected once by its group leader.</summary>
    internal string? EvictedKey { get; init; }

    /// <summary>Gets or initializes a value indicating whether the outer frame establishes range authority. The inner mutation cannot set this flag.</summary>
    internal bool RangeFramed { get; init; }
}
