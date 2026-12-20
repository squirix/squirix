using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>A planning hint. An empty enumeration alone never authorizes an empty seal.</summary>
internal readonly record struct RangeBatchFrontier(HandoffBoundary? Through, int Count, long Bytes, bool More)
{
    internal static async Task<RangeBatchFrontier> PlanAsync<T>(
        NodeCache<T>.InventoryTraversal inventory, RangeTransferIdentity interval,
        IReadOnlyList<GroupIdempotencyRecord> receipts, Func<SlotKey, long> measure,
        CancellationToken token, int maximumKeys = HandoffFields.MaximumPlannedKeys,
        int byteBudget = ReplicaTransferOptions.EntryBatchTargetBytes)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maximumKeys, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maximumKeys, HandoffFields.MaximumPlannedKeys);
        ArgumentOutOfRangeException.ThrowIfLessThan(byteBudget, HandoffFields.ImageChunkBytes);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(byteBudget, ReplicaTransferOptions.EntryBatchTargetBytes);
        var bounds = new Bounds(interval);
        var page = new SortedList<RangeKeyInventory.Position, long>(maximumKeys + 1);
        await foreach (var key in inventory.EnumerateRangeKeysAsync(interval.Start, interval.End, true, token).ConfigureAwait(false))
        {
            var position = RangeKeyInventory.Position.For(key);
            if (!bounds.Contains(position))
                continue;

            long bytes = measure(key);
            if (bytes < 0)
                throw new InvalidDataException("A range item cannot have a negative size.");

            page.Add(position, checked(bytes + ReplicaTransferOptions.EntryFramingBytes +
                WireReader.Utf8.GetByteCount(key.Namespace) + WireReader.Utf8.GetByteCount(key.Key)));
            if (page.Count > maximumKeys)
                break;
        }

        // Receipts are not ordered by the key index. Keep only the lowest K+1 distinct tuples.
        foreach (var receipt in receipts)
        {
            token.ThrowIfCancellationRequested();
            var position = ReceiptPosition(receipt);
            if (!bounds.Contains(position))
                continue;

            // Include expiration outcomes, which the preview handoff codec cannot represent.
            long charge = 128L + WireReader.Utf8.GetByteCount(receipt.OperationScope) + receipt.RoutingKey.Length +
                receipt.OperationFingerprint.Length + receipt.OutcomePayload.Length;
            page[position] = checked(page.GetValueOrDefault(position) + charge);
            if (page.Count > maximumKeys + 1)
                page.RemoveAt(page.Count - 1);
        }

        long total = 0;
        for (int i = 0; i < page.Count; i++)
        {
            // An oversized first tuple travels through the chunk stream, never split its receipt set.
            if (i == maximumKeys || (i > 0 && page.Values[i] > byteBudget - total))
            {
                var last = page.Keys[i - 1].Key;
                return new RangeBatchFrontier(HandoffBoundary.FromKey(last.Namespace, WireReader.Utf8.GetBytes(last.Key)), i, total, true);
            }

            total = checked(total + page.Values[i]);
        }

        return new RangeBatchFrontier(interval.Through, page.Count, total, false);
    }

    /// <summary>The caller holds the frozen export pin while reading both the image and the physical inventory.</summary>
    internal static async Task<bool> CanSealEmptyAsync<T>(
        NodeCache<T>.InventoryTraversal inventory, RangeTransferRecord freeze, Func<RangeBatchPin?> current, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var pin = current();
        if (pin == null || !pin.Covers(freeze) || !RangeRejectionFloor.Covers(pin.Image.Floors, freeze.Identity.Start, freeze.Identity.End))
            return false;

        var interval = freeze.Identity;
        var bounds = new Bounds(interval);
        foreach (var receipt in pin.Image.Receipts)
        {
            token.ThrowIfCancellationRequested();
            if (bounds.Contains(ReceiptPosition(receipt)))
                return false;
        }

        await foreach (var key in inventory.EnumerateRangeKeysAsync(interval.Start, interval.End, true, token).ConfigureAwait(false))
        {
            if (bounds.Contains(RangeKeyInventory.Position.For(key)))
                return false;
        }

        token.ThrowIfCancellationRequested();
        return ReferenceEquals(pin, current());
    }

    internal static RangeKeyInventory.Position ReceiptPosition(GroupIdempotencyRecord receipt)
    {
        if (receipt.IsUnresolved || receipt.RoutingKey.IsEmpty || string.IsNullOrWhiteSpace(receipt.OperationScope))
            throw new InvalidDataException("A range receipt needs a resolved outcome and a complete key identity.");

        return RangeKeyInventory.Position.For(new SlotKey(receipt.OperationScope, WireReader.Utf8.GetString(receipt.RoutingKey.Span)));
    }

    internal readonly struct Bounds
    {
        private readonly RangeTransferIdentity _interval;
        private readonly RangeKeyInventory.Position? _after;
        private readonly RangeKeyInventory.Position? _through;

        internal Bounds(RangeTransferIdentity interval)
        {
            if (!interval.IsValid())
                throw new InvalidDataException("Invalid range batch cursor.");

            _interval = interval;
            _after = Decode(interval.After);
            _through = Decode(interval.Through);
        }

        internal bool Contains(RangeKeyInventory.Position value) =>
            value.Hash >= _interval.Start && value.Hash < _interval.End &&
            (!_after.HasValue || value.CompareTo(_after.Value) > 0) &&
            (!_through.HasValue || value.CompareTo(_through.Value) <= 0);

        private static RangeKeyInventory.Position? Decode(HandoffBoundary? cursor) =>
            cursor == null ? null : RangeKeyInventory.Position.For(new SlotKey(
                WireReader.Utf8.GetString(Convert.FromHexString(cursor.Namespace)),
                WireReader.Utf8.GetString(Convert.FromHexString(cursor.Key))));
    }
}
