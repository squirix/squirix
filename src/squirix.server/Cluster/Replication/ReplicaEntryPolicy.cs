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

    internal bool IsWellFormed(string groupId, in FollowerLogEntry entry) =>
        IsDynamic && ReplicaVotingRecordCodec.HasMarker(entry.PayloadSpan)
            ? IsVotingRecord(in entry)
            : IsGroupRecord(groupId, in entry);

    private static bool IsVotingRecord(in FollowerLogEntry entry) =>
        ReplicaVotingRecordCodec.TryDecode(entry.PayloadSpan, out var voting) && voting.Index == entry.LogIndex && voting.Term == entry.Term;

    private static bool HasCatalogShape(CatalogLogCommand command) => command.Operation switch
    {
        CatalogOperation.Genesis => command is { GenesisDigest.Length: 64, Join: null, AuthenticatedNode: null },
        CatalogOperation.Admit => command is { GenesisDigest: null, Join: not null, AuthenticatedNode.Length: > 0 },
        _ => false,
    };

    private bool IsGroupRecord(string groupId, in FollowerLogEntry entry) =>
        IsDynamic && string.Equals(groupId, CatalogLogCommand.GroupId, StringComparison.Ordinal)
            ? IsCatalogRecord(in entry)
            : ReplicaLogCodec.IsWellFormed(entry.PayloadSpan, entry.LogIndex, entry.Term);

    private bool IsCatalogRecord(in FollowerLogEntry entry) =>
        CatalogLogCodec.TryDecode(in entry, out var command)
            ? command.ClusterId == _clusterId && HasCatalogShape(command)
            : IsLeaderNoop(in entry);
}
