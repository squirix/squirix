using System;
using System.IO;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Validates the record types permitted by the configured group before appending or sending them.</summary>
[Immutable]
internal readonly record struct ReplicaEntryPolicy
{
    private readonly Guid _clusterId;

    private readonly bool _rangeFormat;
    private readonly int _replicaCount;

    internal ReplicaEntryPolicy(Guid clusterId, bool rangeFormat = false, int replicaCount = 0)
    {
        _rangeFormat = rangeFormat;
        _replicaCount = rangeFormat ? replicaCount : 0;
        _clusterId = clusterId != Guid.Empty ? clusterId : throw new ArgumentException("Dynamic replication requires a cluster identity.", nameof(clusterId));
    }

    internal bool IsDynamic => _clusterId != Guid.Empty;

    internal Guid? RangeCluster => _rangeFormat ? _clusterId : null;

    internal static bool IsControlRecord(ReadOnlySpan<byte> payload) => IsRangeTransfer(payload) || RangeGeometryRecord.HasMarker(payload) || RangeRetryRecord.HasMarker(payload) ||
                                                                        RangeGrantRecord.HasMarker(payload) || ReplicaVotingRecordCodec.HasMarker(payload) ||
                                                                        CatalogLogCodec.HasMarker(payload);

    internal static bool IsLeaderNoop(in FollowerLogEntry entry) =>
        ReplicaLogCodec.DecodeBorrowed(entry.Payload) is { } record && record.LogIndex == entry.LogIndex &&
        record.Term == entry.Term &&
        string.Equals(record.RecordKind, GroupRecordKinds.LeaderTerm, StringComparison.Ordinal) &&
        string.Equals(record.OperationScope, ReplicaLeaderOperationId.OperationScope, StringComparison.Ordinal) &&
        string.Equals(record.MutationKind, ReplicaLeaderOperationId.MutationKind, StringComparison.Ordinal) &&
        record is { CacheName.Length: 0, KeyPayload.IsEmpty: true, MutationPayload.IsEmpty: true, ExpiresUtcTicks: 0 } &&
        record.OutcomePayload.Span.SequenceEqual("\0\0\0\0\0"u8);

    internal static bool IsRangeTransfer(ReadOnlySpan<byte> payload) => payload.Length >= 8 && payload.StartsWith("SQR3"u8) && payload[7] != 0 &&
                                                                        !RangeGeometryRecord.HasMarker(payload) && !RangeRetryRecord.HasMarker(payload) &&
                                                                        !RangeGrantRecord.HasMarker(payload);

    internal bool IsCatalogGroup(string group) => IsDynamic && string.Equals(group, CatalogLogCommand.GroupId, StringComparison.Ordinal);

    internal bool IsWellFormed(string groupId, in FollowerLogEntry entry)
    {
        var payload = entry.PayloadSpan;
        return IsDynamic switch
        {
            true when ReplicaVotingRecordCodec.HasMarker(payload) => IsVotingRecord(in entry),
            true when RangeGrantRecord.HasMarker(payload) => _rangeFormat && IsGrant(groupId, in entry),
            true when RangeRetryRecord.HasMarker(payload) => _rangeFormat && IsRetryCollection(groupId, in entry),
            true when RangeGeometryRecord.HasMarker(payload) => _rangeFormat && IsGeometry(groupId, in entry),
            true when IsRangeTransfer(payload) => _rangeFormat && IsRangeParticipant(groupId, in entry),
            _ => IsGroupRecord(groupId, in entry),
        };
    }

    private static bool IsVotingRecord(in FollowerLogEntry entry) =>
        ReplicaVotingRecordCodec.TryDecode(entry.PayloadSpan, out var voting) && voting.Index == entry.LogIndex && voting.Term == entry.Term;

    private bool IsCatalogRecord(in FollowerLogEntry entry)
    {
        if (!CatalogLogCodec.TryDecode(in entry, out var command))
            return IsLeaderNoop(in entry);

        var version = _rangeFormat ? CatalogLogCommand.RangeVersion : CatalogLogCommand.CurrentVersion;
        return command.ClusterId == _clusterId && command.HasShape() && command.Version == version && command.Join?.Matches(_clusterId, _rangeFormat, _replicaCount) != false;
    }

    private bool IsGeometry(string groupId, in FollowerLogEntry entry)
    {
        try
        {
            var record = RangeGeometryRecord.Decode(entry.PayloadSpan);
            return record.Position.Index == entry.LogIndex && record.Position.Term == entry.Term && record.Cluster == _clusterId &&
                   Guid.TryParseExact(groupId, "N", out var group) && record.Group == group;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    private bool IsGrant(string groupId, in FollowerLogEntry entry)
    {
        try
        {
            var record = RangeGrantRecord.Decode(entry.PayloadSpan);
            return record.Position.Index == entry.LogIndex && record.Position.Term == entry.Term && record.Cluster == _clusterId &&
                   Guid.TryParseExact(groupId, "N", out var group) && record.Group == group;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    private bool IsGroupRecord(string groupId, in FollowerLogEntry entry) => true switch
    {
        _ when IsCatalogGroup(groupId) => IsCatalogRecord(in entry),
        _ when _rangeFormat => IsRangeData(groupId, in entry),
        _ => ReplicaLogCodec.IsWellFormed(entry.PayloadSpan, entry.LogIndex, entry.Term),
    };

    private bool IsRangeData(string groupId, in FollowerLogEntry entry)
    {
        if (!RangeMutationCodec.HasMarker(entry.PayloadSpan))
            return IsLeaderNoop(in entry);
        try
        {
            _ = RangeMutationCodec.Read(entry.Payload, new HandoffLogPosition(entry.LogIndex, entry.Term), out var authority);
            return authority.Cluster == _clusterId && Guid.TryParseExact(groupId, "N", out var group) && authority.Route.Owner == group;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    private bool IsRangeParticipant(string groupId, in FollowerLogEntry entry)
    {
        try
        {
            var record = RangeTransferRecord.Decode(entry.PayloadSpan);
            return record.Position.Index == entry.LogIndex && record.Position.Term == entry.Term && record.Identity.Cluster == _clusterId &&
                   Guid.TryParseExact(groupId, "N", out var group) && record.Group == group;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }

    private bool IsRetryCollection(string groupId, in FollowerLogEntry entry)
    {
        try
        {
            var record = RangeRetryRecord.Decode(entry.PayloadSpan);
            return record.Position.Index == entry.LogIndex && record.Position.Term == entry.Term && record.Cluster == _clusterId &&
                   Guid.TryParseExact(groupId, "N", out var group) && record.Group == group;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }
}
