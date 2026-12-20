using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Source grants document accounting only. Transferring capacity requires a separate committed debit and credit.</summary>
internal sealed record RangeTransferPayloadResult(
    GroupIdempotencyRecord[] Receipts, RangeRejectionFloor[] Floors, RangeGrantState[] SourceGrants);

/// <summary>Materializes one isolated participant image while the caller owns the apply lease and the interval is fenced.</summary>
internal sealed class RangeTransferPayload
{
    private readonly NodeCache<SlotValue>.InventoryTraversal _inventory;
    private readonly ICacheRawReader<StoredValue> _raw;
    private readonly IReplicaCacheMutations<StoredValue> _mutations;

    internal RangeTransferPayload(
        NodeCache<SlotValue>.InventoryTraversal inventory, ICacheRawReader<StoredValue> raw, IReplicaCacheMutations<StoredValue> mutations)
    {
        _inventory = inventory;
        _raw = raw;
        _mutations = mutations;
    }

    internal async Task<long> ExportAsync(
        RangeTransferRecord freeze, Func<RangeBatchPin?> current, Stream destination, CancellationToken token)
    {
        var pin = current();
        if (pin == null || !pin.Covers(freeze, allowFloors: true) || !destination.CanSeek || destination.Length != 0 || destination.Position != 0)
            throw new InvalidDataException("A fresh range export requires a pinned source prefix.");

        var interval = freeze.Identity;
        var bounds = new RangeBatchFrontier.Bounds(interval);
        var floors = RangeRejectionFloor.Slice(pin.Image.Floors, interval.Start, interval.End);
        var receipts = new List<GroupIdempotencyRecord>();
        var imports = new Dictionary<int, HandoffLogPosition>();
        foreach (var import in pin.Image.Imports)
            imports.Add(import.Receipt, import.Activation);

        for (int i = 0; i < pin.Image.Receipts.Length; i++)
        {
            token.ThrowIfCancellationRequested();
            var receipt = pin.Image.Receipts[i];
            if (!bounds.Contains(RangeBatchFrontier.ReceiptPosition(receipt)))
                continue;

            if (imports.TryGetValue(i, out var activation))
                receipt = ReplicaTargetActivation.AtTarget(in receipt, activation);
            if (!freeze.Position.Follows(new HandoffLogPosition(receipt.LogIndex, receipt.Term)))
                throw new InvalidDataException("A receipt lies beyond the frozen generation.");

            receipts.Add(receipt);
        }

        await WriteFrameAsync(destination, freeze.Encode(), token).ConfigureAwait(false);
        await WriteFrameAsync(destination, RangeRetryCheckpoint.Pack(floors, receipts), token).ConfigureAwait(false);
        await WriteFrameAsync(destination, RangeGrantCheckpoint.Pack(interval.Parent.Owner, freeze.Position, pin.Image.Grants), token).ConfigureAwait(false);
        await foreach (var key in _inventory.EnumerateRangeKeysAsync(interval.Start, interval.End, true, token).ConfigureAwait(false))
        {
            if (!bounds.Contains(RangeKeyInventory.Position.For(key)))
                continue;

            var entry = _raw.GetEntryRaw(new CacheKey(key.Namespace, key.Key), token);
            if (entry == null || !IsSource(entry.ReplicaOrigin, freeze))
                throw new InvalidDataException("The frozen source inventory no longer matches the cache.");

            var item = new ReplicaHandoffImageItem(new ReplicaStateEntry(key.Namespace, WireReader.Utf8.GetBytes(key.Key),
                ReplicaCacheApplier.EncodeEntry(entry), entry.ExpiresUtc?.Ticks ?? 0));
            await destination.WriteAsync(ReplicaHandoffImageCodec.Encode(item), token).ConfigureAwait(false);
        }

        if (!ReferenceEquals(pin, current()))
            throw new InvalidDataException("Range export was invalidated before completion.");
        return destination.Position;
    }

    // isCurrent also verifies that a collocated source has persisted its freeze before any local change.
    internal async Task<RangeTransferPayloadResult> ActivateAsync(
        RangeTransferManifest manifest, RangeTransferRecord activation, Stream verified, Func<RangeTransferRecord, bool> isCurrent, CancellationToken token)
    {
        RequireCurrent(activation, RangeTransferStep.Activate, isCurrent);
        _ = activation.Encode();
        if (manifest.Identity != activation.Identity || manifest.Freeze != activation.Freeze ||
            manifest.Digest != activation.Digest || manifest.Count != activation.Sequence ||
            !await RangeTransferChunks.CanReuseAsync(manifest, manifest, verified, token).ConfigureAwait(false))
            throw new InvalidDataException("The activation does not identify this pinned stream.");

        var interval = activation.Identity;
        var bounds = new RangeBatchFrontier.Bounds(interval);
        var frozen = RangeTransferRecord.Decode(await ReadFrameAsync(verified, token).ConfigureAwait(false));
        if (frozen.Step != RangeTransferStep.Freeze || frozen.Identity != interval || frozen.Position != activation.Freeze ||
            frozen.Sequence != 0 || frozen.Digest != ReplicaTargetStageDigest.Empty)
            throw new InvalidDataException("Range payload belongs to another fence.");

        var metadata = await ReadFrameAsync(verified, token).ConfigureAwait(false);
        if (!RangeRetryCheckpoint.TryUnpack(metadata, out var floors, out var receipts) ||
            !RangeRejectionFloor.Covers(floors, interval.Start, interval.End) ||
            floors[0].Start != interval.Start || floors[^1].End != interval.End)
            throw new InvalidDataException("Incomplete range retry coverage.");

        foreach (var receipt in receipts)
        {
            if (!bounds.Contains(RangeBatchFrontier.ReceiptPosition(receipt)) ||
                !activation.Freeze.Follows(new HandoffLogPosition(receipt.LogIndex, receipt.Term)))
                throw new InvalidDataException("Receipt outside the authorized source prefix.");
        }

        var grants = RangeGrantCheckpoint.Unpack(interval.Parent.Owner, activation.Freeze, await ReadFrameAsync(verified, token).ConfigureAwait(false));
        var entriesStart = verified.Position;
        RangeKeyInventory.Position? previous = null;
        while (verified.Position < verified.Length)
        {
            var (key, _) = await ReadEntryAsync(verified, frozen, token).ConfigureAwait(false);
            var position = RangeKeyInventory.Position.For(new SlotKey(key.Namespace, key.Key));
            if (!bounds.Contains(position) || (previous.HasValue && position.CompareTo(previous.Value) <= 0))
                throw new InvalidDataException("Out-of-order or foreign transfer tuple.");

            previous = position;
        }

        // Merge the two ordered streams. Only an observed absence in the complete image is a tombstone.
        verified.Position = entriesStart;
        var local = _inventory.EnumerateRangeKeysAsync(interval.Start, interval.End, true, token);
        await using var cursor = local.GetAsyncEnumerator(token);
        bool hasLocal = await cursor.MoveNextAsync().ConfigureAwait(false);
        while (verified.Position < verified.Length)
        {
            var (key, entry) = await ReadEntryAsync(verified, frozen, token).ConfigureAwait(false);
            var incoming = new SlotKey(key.Namespace, key.Key);
            while (hasLocal && RangeKeyInventory.Compare(cursor.Current, incoming) < 0)
                await AdvanceAsync(true).ConfigureAwait(false);

            if (hasLocal && RangeKeyInventory.Compare(cursor.Current, incoming) == 0)
                await AdvanceAsync(false).ConfigureAwait(false);

            RequireCurrent(activation, RangeTransferStep.Activate, isCurrent);
            var origin = new ReplicaEntryOrigin(interval.Target, activation.Position.Index);
            var existing = _raw.GetEntryRaw(key, token);
            if (existing != null && !IsSource(existing.ReplicaOrigin, frozen) &&
                (existing.ReplicaOrigin.Group != interval.Target || existing.ReplicaOrigin.Index > origin.Index))
                throw new InvalidDataException("A newer generation already occupies the target key.");

            await _mutations.SetEntryAsync(string.Empty, key, entry.MoveToReplica(in origin), null, (true, null), token).ConfigureAwait(false);
        }

        while (hasLocal)
            await AdvanceAsync(true).ConfigureAwait(false);
        RequireCurrent(activation, RangeTransferStep.Activate, isCurrent);
        return new RangeTransferPayloadResult(receipts, floors, grants);

        async Task AdvanceAsync(bool remove)
        {
            var key = cursor.Current;
            hasLocal = await cursor.MoveNextAsync().ConfigureAwait(false);
            if (!remove || !bounds.Contains(RangeKeyInventory.Position.For(key)))
                return;

            RequireCurrent(activation, RangeTransferStep.Activate, isCurrent);
            var cacheKey = new CacheKey(key.Namespace, key.Key);
            var existing = _raw.GetEntryRaw(cacheKey, token);
            if (existing == null)
                return;
            var through = existing.ReplicaOrigin;
            if (!IsSource(through, frozen) && (!through.IsKnown || through.Group != interval.Target || through.Index >= activation.Position.Index))
                throw new InvalidDataException("A newer generation blocks range tombstone application.");

            _ = await _mutations.RemoveAsync(string.Empty, cacheKey, true, token, null, through).ConfigureAwait(false);
        }
    }

    internal async Task RetireAsync(RangeTransferRecord retirement, Func<RangeTransferRecord, bool> isCurrent, CancellationToken token)
    {
        RequireCurrent(retirement, RangeTransferStep.Retire, isCurrent);
        _ = retirement.Encode();
        var interval = retirement.Identity;
        var bounds = new RangeBatchFrontier.Bounds(interval);
        var through = new ReplicaEntryOrigin(interval.Parent.Owner, retirement.Freeze.Index);
        await foreach (var key in _inventory.EnumerateRangeKeysAsync(interval.Start, interval.End, true, token).ConfigureAwait(false))
        {
            if (!bounds.Contains(RangeKeyInventory.Position.For(key)))
                continue;
            RequireCurrent(retirement, RangeTransferStep.Retire, isCurrent);
            _ = await _mutations.RemoveAsync(string.Empty, new CacheKey(key.Namespace, key.Key), true, token, null, through).ConfigureAwait(false);
        }

        RequireCurrent(retirement, RangeTransferStep.Retire, isCurrent);
    }

    private static bool IsSource(ReplicaEntryOrigin origin, RangeTransferRecord freeze) =>
        origin.IsKnown && origin.Group == freeze.Identity.Parent.Owner && origin.Index < freeze.Position.Index;

    private static void RequireCurrent(RangeTransferRecord record, RangeTransferStep step, Func<RangeTransferRecord, bool> current)
    {
        if (record.Step != step || !current(record))
            throw new InvalidDataException("This participant no longer holds the committed range decision.");
    }

    private static async Task<(CacheKey Key, NodeCacheEntry<StoredValue> Entry)> ReadEntryAsync(
        Stream source, RangeTransferRecord freeze, CancellationToken token)
    {
        var item = ReplicaHandoffImageCodec.Decode(await ReadFrameAsync(source, token).ConfigureAwait(false));
        if (item.Entry is not { } entry ||
            !JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(entry.Payload.Span, entry.ExpiresUtcTicks, out var restored, out _) ||
            restored == null || !IsSource(restored.ReplicaOrigin, freeze))
            throw new InvalidDataException("Invalid range payload entry or stale source origin.");

        return (new CacheKey(entry.CacheName, WireReader.Utf8.GetString(entry.Key.Span)), restored);
    }

    private static async Task WriteFrameAsync(Stream destination, byte[] bytes, CancellationToken token)
    {
        var size = new byte[sizeof(int)];
        BinaryPrimitives.WriteInt32LittleEndian(size, ReplicaHandoffImageCodec.CheckedLength(bytes.Length));
        await destination.WriteAsync(size, token).ConfigureAwait(false);
        await destination.WriteAsync(bytes, token).ConfigureAwait(false);
    }

    private static async Task<byte[]> ReadFrameAsync(Stream source, CancellationToken token)
    {
        var size = new byte[sizeof(int)];
        await source.ReadExactlyAsync(size, token).ConfigureAwait(false);
        var length = ReplicaHandoffImageCodec.CheckedLength(BinaryPrimitives.ReadInt32LittleEndian(size));
        if (length > source.Length - source.Position)
            throw new InvalidDataException("Truncated range image item.");

        var data = GC.AllocateUninitializedArray<byte>(length);
        await source.ReadExactlyAsync(data, token).ConfigureAwait(false);
        return data;
    }
}
