using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Speculative encoding only. The frozen inventory alone decides which keys exist.</summary>
internal sealed class RangePrecopy
{
    private readonly Dictionary<CacheKey, Saved> _frames = [];
    private readonly RangeTransferIdentity _id;
    private readonly HandoffLogPosition _anchor;
    private int _bytes;

    internal RangePrecopy(RangeTransferIdentity id, HandoffLogPosition anchor)
    {
        _id = id;
        _anchor = anchor;
    }

    internal bool TryAdd(CacheKey key, NodeCacheEntry<StoredValue> entry)
    {
        if (_frames.Count >= HandoffFields.MaximumPlannedKeys || !Reusable(entry) ||
            !entry.ReplicaOrigin.IsKnown || entry.ReplicaOrigin.Group != _id.Parent.Owner || entry.ReplicaOrigin.Index > _anchor.Index ||
            PreparedJournalEntryBase.MeasureEncodedLength(entry) > HandoffPrecopy.MaximumBytes - _bytes)
            return false;

        var frame = RangeTransferPayload.EncodeItem(key, entry);
        if (frame.Length > HandoffPrecopy.MaximumBytes - _bytes)
            return false;

        // The Acorin adapter creates a new wrapper per read. Keep evidence independent of the wrapper
        // and of the source page lifetime. Variable values borrow only the bytes in our own bounded frame.
        var value = entry.Value;
        ReadOnlyMemory<byte> bytes = default;
        if (Variable(value))
        {
            var item = ReplicaHandoffImageCodec.Decode(frame.AsMemory(ReplicaHandoffImageCodec.PrefixLength));
            if (item.Entry is not { } encoded || !encoded.Payload.Span.EndsWith(value.Memory.Span))
                return false;
            bytes = encoded.Payload[^value.Memory.Length..];
        }

        var saved = new Saved(
            frame,
            entry.ReplicaOrigin,
            entry.InheritedVersion,
            entry.Version,
            entry.ExpiresUtc,
            entry.Tags,
            value.Kind,
            value.Integer,
            bytes);
        if (!_frames.TryAdd(key, saved))
            return false;

        _bytes += frame.Length;
        return true;
    }

    internal async Task<RangePrecopy?> VerifyAsync(IFollowerLog log, RangeTransferRecord freeze, ulong applied, CancellationToken token)
    {
        if (_frames.Count == 0 || _id != freeze.Identity ||
            await log.GetTermAtAsync(_anchor.Index, token).ConfigureAwait(false) != _anchor.Term)
            return null;

        var suffix = await RangeLogSuffix.ReadSuffixAsync(log, _id, _anchor, freeze, applied, token).ConfigureAwait(false);
        if (suffix == null)
            return null;

        // A changed key or eviction must be reread at the fence. Never replay a speculative outcome.
        var codec = new RangeMutationCodec(_id.Cluster, _id.Parent, _id.SourceConfiguration);
        foreach (var item in suffix)
        {
            if (item.LogIndex == freeze.Position.Index || ReplicaEntryPolicy.IsLeaderNoop(in item))
                continue;

            var change = codec.Decode(item.Payload, new HandoffLogPosition(item.LogIndex, item.Term));
            if (string.Equals(change.MutationKind, ReplicaAtomicRemove.Kind, StringComparison.Ordinal))
            {
                foreach (var key in ReplicaAtomicRemove.ReadKeys(in change))
                    _ = _frames.Remove(new CacheKey(change.CacheName, key));
                continue;
            }

            _ = _frames.Remove(new CacheKey(change.CacheName, WireReader.Utf8.GetString(change.KeyPayload.Span)));
            if (change.EvictedKey != null)
                _ = _frames.Remove(new CacheKey(change.CacheName, change.EvictedKey));
        }

        return this;
    }

    internal byte[]? Find(CacheKey key, NodeCacheEntry<StoredValue> entry)
    {
        if (!_frames.TryGetValue(key, out var saved) || !Reusable(entry) || saved.Origin != entry.ReplicaOrigin ||
            saved.Inherited != entry.InheritedVersion || saved.Version != entry.Version || saved.Deadline != entry.ExpiresUtc ||
            !ReferenceEquals(saved.Tags, entry.Tags) || saved.Kind != entry.Value.Kind)
            return null;

        var same = Variable(entry.Value) ? saved.Bytes.Span.SequenceEqual(entry.Value.Memory.Span) : saved.Bits == entry.Value.Integer;
        return same ? saved.Frame : null;
    }

    private static bool Reusable(NodeCacheEntry<StoredValue> entry) =>
        entry.Expiration == null && entry.ExpectedVersion == null && entry.PendingWrite == null &&
        entry.Value is { IsReference: false, IsAcorinReference: false };

    private static bool Variable(StoredValue value) =>
        value.Kind is StoredValueKind.Text or StoredValueKind.Binary or StoredValueKind.Json;

    private readonly record struct Saved(
        byte[] Frame,
        ReplicaEntryOrigin Origin,
        ReplicaEntryVersion? Inherited,
        long Version,
        DateTime? Deadline,
        FrozenDictionary<string, string>? Tags,
        StoredValueKind Kind,
        long Bits,
        ReadOnlyMemory<byte> Bytes);
}
