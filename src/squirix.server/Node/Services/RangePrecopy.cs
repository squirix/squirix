using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Speculative encoding only. The frozen inventory alone decides which keys exist.</summary>
internal sealed class RangePrecopy
{
    private readonly Dictionary<SlotKey, (WeakReference<NodeCacheEntry<StoredValue>> Entry, byte[] Frame)> _frames = [];
    private readonly RangeTransferIdentity _id;
    private readonly HandoffLogPosition _anchor;
    private int _bytes;

    internal RangePrecopy(RangeTransferIdentity id, HandoffLogPosition anchor)
    {
        _id = id;
        _anchor = anchor;
    }

    internal bool Fits(NodeCacheEntry<StoredValue> entry) =>
        _frames.Count < HandoffFields.MaximumPlannedKeys && entry.Value.EstimatedPayloadBytes <= HandoffPrecopy.MaximumBytes - _bytes;

    internal bool TryAdd(SlotKey key, NodeCacheEntry<StoredValue> entry, byte[] frame)
    {
        if (_frames.Count >= HandoffFields.MaximumPlannedKeys || frame.Length > HandoffPrecopy.MaximumBytes - _bytes ||
            !entry.ReplicaOrigin.IsKnown || entry.ReplicaOrigin.Group != _id.Parent.Owner || entry.ReplicaOrigin.Index > _anchor.Index ||
            !_frames.TryAdd(key, (new(entry), frame)))
            return false;

        _bytes += frame.Length;
        return true;
    }

    internal async Task<RangePrecopy?> VerifyAsync(IFollowerLog log, RangeTransferRecord freeze, ulong applied, CancellationToken token)
    {
        if (_frames.Count == 0 || _id != freeze.Identity ||
            await log.GetTermAtAsync(_anchor.Index, token).ConfigureAwait(false) != _anchor.Term)
            return null;

        var suffix = await RangeTransferChunks.ReadSuffixAsync(log, _id, _anchor, freeze, applied, token).ConfigureAwait(false);
        if (suffix == null)
            return null;

        // A changed key or eviction must be reread at the fence. Never replay a speculative outcome.
        var codec = new RangeMutationCodec(_id.Cluster, _id.Parent, _id.SourceConfiguration);
        foreach (var item in suffix)
        {
            if (item.LogIndex == freeze.Position.Index || ReplicaEntryPolicy.IsLeaderNoop(in item))
                continue;

            var change = codec.Decode(item.Payload, new HandoffLogPosition(item.LogIndex, item.Term));
            _ = _frames.Remove(new SlotKey(change.CacheName, WireReader.Utf8.GetString(change.KeyPayload.Span)));
            if (change.EvictedKey != null)
                _ = _frames.Remove(new SlotKey(change.CacheName, change.EvictedKey));
        }

        return this;
    }

    internal byte[]? Find(SlotKey key, NodeCacheEntry<StoredValue> entry) =>
        _frames.TryGetValue(key, out var saved) && saved.Entry.TryGetTarget(out var original) && ReferenceEquals(original, entry)
            ? saved.Frame : null;
}
