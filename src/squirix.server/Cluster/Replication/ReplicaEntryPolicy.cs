using System;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Validates the record types permitted by the configured group before appending or sending them.</summary>
[Immutable]
internal readonly record struct ReplicaEntryPolicy
{
    private readonly Guid _clusterId;

    internal ReplicaEntryPolicy(Guid clusterId)
    {
        _clusterId = clusterId != Guid.Empty ? clusterId : throw new ArgumentException("Dynamic replication requires a cluster identity.", nameof(clusterId));
    }

    internal bool IsDynamic => _clusterId != Guid.Empty;

    internal static bool IsLeaderNoop(in FollowerLogEntry entry) =>
        ReplicaLogCodec.DecodeBorrowed(entry.Payload) is { } record && record.LogIndex == entry.LogIndex && record.Term == entry.Term &&
        string.Equals(record.RecordKind, GroupRecordKinds.LeaderTerm, StringComparison.Ordinal) &&
        string.Equals(record.OperationScope, ReplicaLeaderOperationId.OperationScope, StringComparison.Ordinal) &&
        string.Equals(record.MutationKind, ReplicaLeaderOperationId.MutationKind, StringComparison.Ordinal) &&
        record is { CacheName.Length: 0, KeyPayload.IsEmpty: true, MutationPayload.IsEmpty: true, ExpiresUtcTicks: 0 } &&
        record.OutcomePayload.Span.SequenceEqual("\0\0\0\0\0"u8);

    internal static bool IsControlRecord(ReadOnlySpan<byte> payload) =>
        ReplicaVotingRecordCodec.HasMarker(payload) || CatalogLogCodec.HasMarker(payload) ||
        ReplicaSourceHandoffCodec.HasMarker(payload) || ReplicaTargetStageCodec.HasMarker(payload);

    internal bool IsCatalogGroup(string group) => IsDynamic && string.Equals(group, CatalogLogCommand.GroupId, StringComparison.Ordinal);

    internal bool IsWellFormed(string groupId, in FollowerLogEntry entry)
    {
        var payload = entry.PayloadSpan;
        return IsDynamic switch
        {
            true when ReplicaVotingRecordCodec.HasMarker(payload) => IsVotingRecord(in entry),
            true when ReplicaSourceHandoffCodec.HasMarker(payload) => IsSourceHandoffRecord(groupId, in entry),
            true when ReplicaTargetStageCodec.HasMarker(payload) => IsTargetStageRecord(groupId, in entry),
            _ => IsGroupRecord(groupId, in entry),
        };
    }

    private static bool IsVotingRecord(in FollowerLogEntry entry) =>
        ReplicaVotingRecordCodec.TryDecode(entry.PayloadSpan, out var voting) && voting.Index == entry.LogIndex && voting.Term == entry.Term;

    private bool IsSourceHandoffRecord(string groupId, in FollowerLogEntry entry) =>
        Guid.TryParseExact(groupId, "N", out var group) &&
        ReplicaSourceHandoffCodec.TryDecode(entry.PayloadSpan, entry.LogIndex, entry.Term, out var record) &&
        record.ClusterId == _clusterId && record.Intent.Source == group;

    private bool IsTargetStageRecord(string groupId, in FollowerLogEntry entry) =>
        Guid.TryParseExact(groupId, "N", out var group) &&
        ReplicaTargetStageCodec.TryDecode(entry.PayloadSpan, entry.LogIndex, entry.Term, out var record) &&
        record.ClusterId == _clusterId && (record.SourceImage ? record.Intent.Source : record.Intent.Target) == group;

    private bool IsGroupRecord(string groupId, in FollowerLogEntry entry) =>
        IsCatalogGroup(groupId)
            ? IsCatalogRecord(in entry)
            : ReplicaLogCodec.IsWellFormed(entry.PayloadSpan, entry.LogIndex, entry.Term);

    private bool IsCatalogRecord(in FollowerLogEntry entry) =>
        CatalogLogCodec.TryDecode(in entry, out var command)
            ? command.ClusterId == _clusterId && command.HasShape()
            : IsLeaderNoop(in entry);
}
