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

/// <summary>Only charges tied to this exact freeze travel with the entries and retry evidence.</summary>
internal sealed record RangeTransferPayloadResult(
    GroupIdempotencyRecord[] Receipts, RangeRejectionFloor[] Floors, RangeFreezeGrant[] SourceGrants)
{
    internal Dictionary<string, List<string>> Entries { get; init; } = new(StringComparer.Ordinal);
}

/// <summary>Materializes one isolated participant image while the caller owns the apply lease and the interval is fenced.</summary>
internal sealed partial class RangeTransferPayload
{
    private readonly NodeCache<SlotValue>.InventoryTraversal _inventory;
    private readonly ICacheRawReader<StoredValue> _raw;
    private readonly IReplicaCacheMutations<StoredValue> _mutations;
    private readonly RangeHandoffEvents? _events;

    internal RangeTransferPayload(
        NodeCache<SlotValue>.InventoryTraversal inventory, ICacheRawReader<StoredValue> raw, IReplicaCacheMutations<StoredValue> mutations,
        RangeHandoffEvents? events = null)
    {
        _inventory = inventory;
        _raw = raw;
        _mutations = mutations;
        _events = events;
    }

    internal ReplicaEntryOrigin? CurrentOrigin(CacheKey key) => _raw.GetEntryRaw(key, CancellationToken.None)?.ReplicaOrigin;

    internal ValueTask<bool> RemoveThroughAsync(CacheKey key, ReplicaEntryOrigin through) =>
        _mutations.RemoveAsync(string.Empty, key, true, CancellationToken.None, null, through);

    internal async Task<RangePrecopy?> PrepareAsync(RangeTransferIdentity id, HandoffLogPosition anchor, CancellationToken token)
    {
        var bounds = new RangeBatchFrontier.Bounds(id);
        var copy = new RangePrecopy(id, anchor);
        var count = 0;
        await foreach (var key in _inventory.EnumerateRangeKeysAsync(id.Start, id.End, true, token).ConfigureAwait(false))
        {
            if (!bounds.Contains(RangeKeyInventory.Position.For(key)))
                continue;

            var entry = _raw.GetEntryRaw(new CacheKey(key.Namespace, key.Key), token);
            if (entry == null || !copy.TryAdd(key, entry))
                break;
            count++;
        }

        return count == 0 ? null : copy;
    }

    internal static byte[] EncodeItem(SlotKey key, NodeCacheEntry<StoredValue> entry)
    {
        var item = new ReplicaHandoffImageItem(new ReplicaStateEntry(key.Namespace, WireReader.Utf8.GetBytes(key.Key),
            ReplicaCacheApplier.EncodeEntry(entry), entry.ExpiresUtc?.Ticks ?? 0));
        return ReplicaHandoffImageCodec.Encode(item);
    }

    internal async Task<long> ExportAsync(
        RangeTransferRecord freeze, Func<RangeBatchPin?> current, Stream destination, CancellationToken token,
        RangePrecopy? copy = null, long maximumBytes = long.MaxValue)
    {
        var pin = current();
        if (pin == null || !pin.Covers(freeze, allowFloors: true) || !destination.CanSeek || destination.Length != 0 || destination.Position != 0)
            throw new InvalidDataException("A fresh range export requires a pinned source prefix.");

        var remaining = new Dictionary<string, (RangeGrantState Grant, int Count)>(StringComparer.Ordinal);
        if (pin.Image.Quota is { Limit: > 0 })
        {
            foreach (var grant in pin.Image.Grants)
            {
                var count = RangeOccupiedCharges.Debit(grant, freeze);
                if (count > 0)
                    remaining.Add(grant.Cache, (grant, count));
            }
        }

        // A zero-chunk seal is meaningful only for this exact applied freeze and an unadvanced retry floor.
        if (await RangeBatchFrontier.CanSealEmptyAsync(_inventory, freeze, current, token).ConfigureAwait(false))
        {
            if (remaining.Count != 0 || !ReferenceEquals(pin, current()))
                throw new InvalidDataException("A fresh absence proof requires the same frozen generation.");
            _events?.Observe(freeze.Identity, "image");
            return 0;
        }

        var interval = freeze.Identity;
        var bounds = new RangeBatchFrontier.Bounds(interval);
        var floors = RangeRejectionFloor.Slice(pin.Image.Floors, interval.Start, interval.End);
        var receipts = new List<GroupIdempotencyRecord>();
        var namespaces = new HashSet<string>(StringComparer.Ordinal);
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
                receipt = receipt with { LogIndex = activation.Index, Term = activation.Term };
            if (!freeze.Position.Follows(new HandoffLogPosition(receipt.LogIndex, receipt.Term)))
                throw new InvalidDataException("A receipt lies beyond the frozen generation.");

            receipts.Add(receipt);
            _ = namespaces.Add(receipt.OperationScope);
        }

        await WriteFrameAsync(destination, freeze.Encode(), maximumBytes, token).ConfigureAwait(false);
        var retry = RangeRetryCheckpoint.TryPack(floors, receipts,
            Math.Min(ReplicaTransferOptions.MessageBudgetBytes, maximumBytes - destination.Position - sizeof(int)));
        if (retry == null)
            throw new RangeExportLimitException();
        await WriteFrameAsync(destination, retry, maximumBytes, token).ConfigureAwait(false);
        int exportedKeys = 0;
        await foreach (var key in _inventory.EnumerateRangeKeysAsync(interval.Start, interval.End, true, token).ConfigureAwait(false))
        {
            if (!bounds.Contains(RangeKeyInventory.Position.For(key)))
                continue;

            var entry = _raw.GetEntryRaw(new CacheKey(key.Namespace, key.Key), token);
            if (entry == null || !IsSource(entry.ReplicaOrigin, freeze))
                throw new InvalidDataException("The frozen source inventory no longer matches the cache.");

            if (pin.Image.Quota is { Limit: > 0 })
            {
                if (!remaining.TryGetValue(key.Namespace, out var units) || !units.Grant.Keys.Contains(key.Key))
                    throw new InvalidDataException("A frozen value has no matching capacity debit.");
                if (units.Count == 1)
                    _ = remaining.Remove(key.Namespace);
                else
                    remaining[key.Namespace] = (units.Grant, units.Count - 1);
            }

            _ = namespaces.Add(key.Namespace);
            var encoded = copy?.Find(key, entry) ?? EncodeItem(key, entry);
            if (encoded.Length > maximumBytes - destination.Position)
                throw new RangeExportLimitException();
            await destination.WriteAsync(encoded, token).ConfigureAwait(false);
            exportedKeys++;
        }

        if (remaining.Count != 0)
            throw new InvalidDataException("The frozen inventory omitted a charged key.");

        // The trailer covers only namespaces seen in the frozen stream, including receipt-only namespaces.
        var proof = RangeFreezeGrant.Pack(pin.Image.Grants, freeze, namespaces);
        await WriteFrameAsync(destination, proof, maximumBytes, token).ConfigureAwait(false);
        if (!ReferenceEquals(pin, current()))
            throw new InvalidDataException("Range export was invalidated before completion.");
        _events?.Observe(interval, "image", exportedKeys, destination.Position);
        return destination.Position;
    }

    /// <summary>Revalidates the complete sealed stream without reapplying effects already durable in the cache.</summary>
    internal static async Task<RangeTransferPayloadResult> ReadMetadataAsync(
        RangeTransferManifest manifest, RangeTransferRecord activation, Stream verified, CancellationToken token) =>
        (await ReadVerifiedAsync(manifest, activation, verified, token).ConfigureAwait(false)).Payload;

    private static async Task<(RangeTransferPayloadResult Payload, RangeTransferRecord Frozen, long EntriesEnd)> ReadVerifiedAsync(
        RangeTransferManifest manifest, RangeTransferRecord activation, Stream verified, CancellationToken token)
    {
        if (activation.Step != RangeTransferStep.Activate)
            throw new InvalidDataException("A verified range stream requires a committed activation.");
        _ = activation.Encode();
        if (manifest.Identity != activation.Identity || manifest.Freeze != activation.Freeze ||
            manifest.Digest != activation.Digest || manifest.Count != activation.Sequence ||
            !await RangeTransferChunks.CanReuseAsync(manifest, manifest, verified, token).ConfigureAwait(false))
            throw new InvalidDataException("The activation does not identify this pinned stream.");

        var interval = activation.Identity;
        if (manifest.Length == 0)
        {
            // The coordinator independently re-exports the source before committing the exact zero-chunk seal.
            if (activation.Sequence != 0 || activation.Digest != ReplicaTargetStageDigest.Empty)
                throw new InvalidDataException("Invalid range absence proof.");

            var empty = new RangeTransferPayloadResult([], [new(interval.Start, interval.End, -1)], []);
            var fence = new RangeTransferRecord(interval, activation.Freeze, RangeTransferStep.Freeze,
                activation.Freeze, 0, ReplicaTargetStageDigest.Empty);
            return (empty, fence, 0);
        }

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

        var policies = new HashSet<string>(StringComparer.Ordinal);
        foreach (var receipt in receipts)
            _ = policies.Add(receipt.OperationScope);
        var entriesStart = verified.Position;
        var entriesByCache = new Dictionary<string, List<string>>(StringComparer.Ordinal);
        RangeKeyInventory.Position? previous = null;
        while (true)
        {
            var frameStart = verified.Position;
            var bytes = await ReadFrameAsync(verified, token).ConfigureAwait(false);
            if (verified.Position == verified.Length)
            {
                var grants = RangeFreezeGrant.Unpack(bytes, frozen, policies);
                foreach (var grant in grants)
                {
                    if (grant.Units > 0 && (!entriesByCache.TryGetValue(grant.Cache, out var keys) || keys.Count != grant.Units))
                        throw new InvalidDataException("A frozen debit must match the transferred keys.");
                }

                verified.Position = entriesStart;
                return (new RangeTransferPayloadResult(receipts, floors, grants) { Entries = entriesByCache }, frozen, frameStart);
            }

            var (key, item) = DecodeItem(bytes);
            _ = ResolveEntry(item, frozen, null);
            var position = RangeKeyInventory.Position.For(new SlotKey(key.Namespace, key.Key));
            if (!bounds.Contains(position) || (previous.HasValue && position.CompareTo(previous.Value) <= 0))
                throw new InvalidDataException("Out-of-order or foreign transfer tuple.");

            _ = policies.Add(key.Namespace);
            if (!entriesByCache.TryGetValue(key.Namespace, out var entries))
                entriesByCache.Add(key.Namespace, entries = []);
            entries.Add(key.Key);
            previous = position;
        }
    }

    // isCurrent also verifies that a collocated source has persisted its freeze before any local change.
    internal async Task<RangeTransferPayloadResult> ActivateAsync(
        RangeTransferManifest manifest, RangeTransferRecord activation, Stream verified, Func<RangeTransferRecord, bool> isCurrent, CancellationToken token,
        (IFollowerLog Log, ulong Through)? replay = null, Func<CancellationToken, ValueTask>? itemApplied = null,
        Func<CacheKey, ulong, ulong, CancellationToken, ValueTask<bool>>? wasTransferred = null)
    {
        RequireCurrent(activation, RangeTransferStep.Activate, isCurrent);
        var (payload, frozen, entriesEnd) = await ReadVerifiedAsync(manifest, activation, verified, token).ConfigureAwait(false);
        var interval = activation.Identity;
        var bounds = new RangeBatchFrontier.Bounds(interval);

        // Merge the two ordered streams. Only an observed absence in the complete image is a tombstone.
        var local = _inventory.EnumerateRangeKeysAsync(interval.Start, interval.End, true, token);
        await using var cursor = local.GetAsyncEnumerator(token);
        bool hasLocal = await cursor.MoveNextAsync().ConfigureAwait(false);
        while (verified.Position < entriesEnd)
        {
            var (key, item) = DecodeItem(await ReadFrameAsync(verified, token).ConfigureAwait(false));
            var incoming = new SlotKey(key.Namespace, key.Key);
            while (hasLocal && RangeKeyInventory.Compare(cursor.Current, incoming) < 0)
                await AdvanceAsync(true).ConfigureAwait(false);

            if (hasLocal && RangeKeyInventory.Compare(cursor.Current, incoming) == 0)
                await AdvanceAsync(false).ConfigureAwait(false);

            RequireCurrent(activation, RangeTransferStep.Activate, isCurrent);
            if (replay is { } prefix && wasTransferred != null &&
                await wasTransferred(key, activation.Position.Index, prefix.Through, token).ConfigureAwait(false))
                continue;

            var origin = new ReplicaEntryOrigin(interval.Target, activation.Position.Index);
            var existing = _raw.GetEntryRaw(key, token);
            if (existing != null && !IsSource(existing.ReplicaOrigin, frozen) &&
                (existing.ReplicaOrigin.Group != interval.Target || existing.ReplicaOrigin.Index > origin.Index))
            {
                if (await IsLaterWriteAsync(key, existing.ReplicaOrigin).ConfigureAwait(false))
                    continue;
                throw new InvalidDataException($"Conflicting target entry at {existing.ReplicaOrigin.Group:N}/{existing.ReplicaOrigin.Index} during activation {interval.Target:N}/{origin.Index}.");
            }

            var entry = ResolveEntry(item, frozen, existing);
            await _mutations.SetEntryAsync(string.Empty, key, entry.MoveToReplica(in origin), null, (true, null), token).ConfigureAwait(false);
            if (itemApplied != null)
                await itemApplied(token).ConfigureAwait(false);
        }

        while (hasLocal)
            await AdvanceAsync(true).ConfigureAwait(false);
        RequireCurrent(activation, RangeTransferStep.Activate, isCurrent);
        return payload;

        // The cache journal may have persisted a later committed write before the group's
        // applied checkpoint advanced. Keep it only with exact WAL evidence. Ordered replay
        // still validates every intervening command and reapplies the authoritative value.
        async ValueTask<bool> IsLaterWriteAsync(CacheKey key, ReplicaEntryOrigin origin)
        {
            if (replay is not { } prefix || origin.Index > prefix.Through || origin.Group != interval.Target || origin.Index <= activation.Position.Index ||
                prefix.Log.GroupId != interval.Target.ToString("N"))
                return false;

            var entries = await prefix.Log.GetCommittedEntriesAsync(origin.Index - 1, 1, token).ConfigureAwait(false);
            if (entries.Count != 1 || entries[0].LogIndex != origin.Index || !RangeMutationCodec.HasMarker(entries[0].PayloadSpan))
                return false;

            var entry = entries[0];
            var mutation = RangeMutationCodec.Read(entry.Payload, new(entry.LogIndex, entry.Term), out var authority);
            return authority.Cluster == interval.Cluster && authority.Route.Owner == interval.Target &&
                mutation.CacheName == key.Namespace && WireReader.Utf8.GetString(mutation.KeyPayload.Span) == key.Key &&
                ReplicaCacheApplier.ResolveEffect(in mutation) == ReplicaEffectKind.Upsert;
        }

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
            if (replay is { } applied && wasTransferred != null &&
                await wasTransferred(cacheKey, activation.Position.Index, applied.Through, token).ConfigureAwait(false))
                return;

            var through = existing.ReplicaOrigin;
            if (!IsSource(through, frozen) && (!through.IsKnown || through.Group != interval.Target || through.Index >= activation.Position.Index))
            {
                if (await IsLaterWriteAsync(cacheKey, through).ConfigureAwait(false))
                    return;
                throw new InvalidDataException("A newer generation blocks range tombstone application.");
            }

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

    private static (CacheKey Key, ReplicaStateEntry Entry) DecodeItem(byte[] bytes)
    {
        var item = ReplicaHandoffImageCodec.Decode(bytes);
        if (item.Entry is not { } entry)
            throw new InvalidDataException("Expected a range payload entry.");

        return (new CacheKey(entry.CacheName, WireReader.Utf8.GetString(entry.Key.Span)), entry);
    }

    // The full sealed image was checked before the merge. Only reuse owned bytes, never a borrowed page or handle.
    internal static NodeCacheEntry<StoredValue> ResolveEntry(
        ReplicaStateEntry entry, RangeTransferRecord freeze, NodeCacheEntry<StoredValue>? local)
    {
        if (local != null && IsSource(local.ReplicaOrigin, freeze) && local.PendingWrite == null && local.ExpectedVersion == null &&
            local.Expiration == null && (local.ExpiresUtc?.Ticks ?? 0) == entry.ExpiresUtcTicks &&
            !local.Value.IsReference && !local.Value.IsAcorinReference && !local.Value.IsSlice &&
            entry.Payload.Span.SequenceEqual(ReplicaCacheApplier.EncodeEntry(local)))
            return local;

        if (!JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(entry.Payload.Span, entry.ExpiresUtcTicks, out var restored, out _) ||
            restored == null || !IsSource(restored.ReplicaOrigin, freeze))
            throw new InvalidDataException("Invalid range payload entry or stale source origin.");

        return restored;
    }

    private static async Task WriteFrameAsync(Stream destination, byte[] bytes, long maximumBytes, CancellationToken token)
    {
        if (bytes.Length > ReplicaTransferOptions.MessageBudgetBytes || (long)bytes.Length + sizeof(int) > maximumBytes - destination.Position)
            throw new RangeExportLimitException();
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
