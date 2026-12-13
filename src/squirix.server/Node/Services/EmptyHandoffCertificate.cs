using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Recognizes an empty image only at the exact committed and locally applied source fence.</summary>
internal static class EmptyHandoffCertificate
{
    internal static async Task<ReplicaTargetStageRecord?> ProposeAsync(
        ILocalCacheOwner<StoredValue> cache, IFollowerLog log, ReplicaSourceHandoffRecord freeze, ulong appliedIndex, CancellationToken token)
    {
        if (appliedIndex < freeze.Position.Index || !Guid.TryParseExact(log.GroupId, "N", out var group) ||
            group != freeze.Intent.Source || !log.Idempotency.OutcomesRebuilt ||
            log.Idempotency.HasUnresolvedThrough(freeze.Position.Index))
            return null;

        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        if (status.CommitIndex < freeze.Position.Index ||
            !await HasExactFenceAsync(log, freeze, status.CommitIndex, token).ConfigureAwait(false))
            return null;

        var interval = freeze.Intent;
        await foreach (var key in HandoffSlotKeys.EnumerateAsync(cache, interval.Slot, token).ConfigureAwait(false))
        {
            if (HandoffInterval.Contains(interval, key.Namespace, Encoding.UTF8.GetBytes(key.Key)))
                return null;
        }

        foreach (var outcome in log.Idempotency.ExportResolved(out _, freeze.Position.Index, interval.Slot))
        {
            if (HandoffInterval.Contains(interval, outcome.OperationScope, outcome.RoutingKey.Span))
                return null;
        }

        return log.Idempotency.Floors.Read(interval.Slot) >= 0
            ? null
            : new ReplicaTargetStageRecord(
                1, freeze.ClusterId, default, ReplicaTargetStageAction.Seal, interval, freeze.Position, Digest: ReplicaTargetStageDigest.Empty);
    }

    internal static bool Matches(HandoffPeerReceipt source, in HandoffLogPosition barrier) =>
        source.Ready is { } ready && ready.Follows(in barrier) && source.Freeze == barrier && source.Chunks == 0 &&
        HasEmptyDigest(source.Digest);

    internal static CatalogTransferDecision? TargetDecision(HandoffPeerReceipt? target, in HandoffLogPosition barrier) =>
        target?.Ready is { } ready && ready.IsValid() && target.Freeze == barrier && target.Chunks == 0 &&
        HasEmptyDigest(target.Digest)
            ? new CatalogTransferDecision(barrier, ready, ReplicaTargetStageDigest.Empty)
            : null;

    internal static bool HasEmptyDigest(string? digest) => ReplicaTargetStageDigest.Empty.AsSpan().SequenceEqual(digest);

    private static async Task<bool> HasExactFenceAsync(
        IFollowerLog log, ReplicaSourceHandoffRecord freeze, ulong commitIndex, CancellationToken token)
    {
        var fences = await log.ReadSourceFencesAsync(commitIndex, token).ConfigureAwait(false);
        foreach (var slot in fences)
        {
            if (slot.Slot == freeze.Intent.Slot)
                return slot.Frozen is { } active && active.Intent == freeze.Intent && active.Position == freeze.Position;
        }

        return false;
    }
}
