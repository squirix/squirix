using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>A planning hint. An empty enumeration alone never authorizes an empty seal.</summary>
/// <param name="Through">Inclusive end cursor.</param>
/// <param name="Count">Number of keys in the proposed batch.</param>
/// <param name="Bytes">Estimated encoded size in bytes.</param>
/// <param name="More">Whether more keys remain.</param>
internal readonly record struct RangeBatchFrontier(HandoffBoundary? Through, int Count, long Bytes, bool More)
{
    /// <summary>The caller holds the frozen export pin while reading both the image and the physical inventory.</summary>
    /// <param name="inventory">Enumerates the physical keys within the interval.</param>
    /// <param name="freeze">The committed source fence.</param>
    /// <param name="current">Returns the active export pin.</param>
    /// <param name="token">Cancels inventory enumeration.</param>
    /// <returns>Whether the frozen image and physical inventory permit an empty seal.</returns>
    internal static async Task<bool> CanSealEmptyAsync(RangeKeyReader inventory, RangeTransferRecord freeze, Func<RangeBatchPin?> current, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var pin = current();
        if (pin?.Covers(freeze) != true || !RangeRejectionFloor.Covers(pin.Image.Floors, freeze.Identity.Start, freeze.Identity.End))
            return false;

        var interval = freeze.Identity;
        var bounds = new Bounds(interval);
        foreach (var receipt in pin.Image.Receipts)
        {
            token.ThrowIfCancellationRequested();
            if (bounds.Contains(ReceiptPosition(in receipt)))
                return false;
        }

        await foreach (var key in inventory(interval.Start, interval.End, token).ConfigureAwait(false))
        {
            if (bounds.Contains(AcorinRangePosition.For(key)))
                return false;
        }

        token.ThrowIfCancellationRequested();
        return ReferenceEquals(pin, current());
    }

    internal static async Task<RangeBatchFrontier> PlanAsync(
        RangeKeyReader inventory,
        RangeTransferIdentity interval,
        IReadOnlyList<GroupIdempotencyRecord> receipts,
        Func<CacheKey, long> measure,
        CancellationToken token,
        int maximumKeys = HandoffFields.MaximumPlannedKeys,
        int byteBudget = ReplicaTransferOptions.EntryBatchTargetBytes)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maximumKeys, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maximumKeys, HandoffFields.MaximumPlannedKeys);
        ArgumentOutOfRangeException.ThrowIfLessThan(byteBudget, HandoffFields.ImageChunkBytes);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(byteBudget, ReplicaTransferOptions.EntryBatchTargetBytes);
        var bounds = new Bounds(interval);
        var page = new SortedList<AcorinRangePosition, long>(maximumKeys + 1);
        await foreach (var key in inventory(interval.Start, interval.End, token).ConfigureAwait(false))
        {
            var position = AcorinRangePosition.For(key);
            if (!bounds.Contains(in position))
                continue;

            var bytes = measure(key);
            if (bytes < 0)
                throw new InvalidDataException("A range item cannot have a negative size.");

            var size = checked(bytes + ReplicaTransferOptions.EntryFramingBytes + WireReader.Utf8.GetByteCount(key.Namespace) + WireReader.Utf8.GetByteCount(key.Key));
            page.Add(position, size);
            if (page.Count > maximumKeys)
                break;
        }

        // Receipts are not ordered by the key index. Keep only the lowest K+1 distinct tuples.
        for (var i = 0; i < receipts.Count; i++)
        {
            var receipt = receipts[i];
            token.ThrowIfCancellationRequested();
            var position = ReceiptPosition(in receipt);
            if (!bounds.Contains(in position))
                continue;

            // Include expiration outcomes, which the preview handoff codec cannot represent.
            var charge = 128L + WireReader.Utf8.GetByteCount(receipt.OperationScope) + receipt.RoutingKey.Length + receipt.OperationFingerprint.Length +
                         receipt.OutcomePayload.Length;
            page[position] = checked(page.GetValueOrDefault(position) + charge);
            if (page.Count > maximumKeys + 1)
                page.RemoveAt(page.Count - 1);
        }

        return SelectFrontier(interval, maximumKeys, byteBudget, page);
    }

    internal static AcorinRangePosition ReceiptPosition(in GroupIdempotencyRecord receipt)
    {
        return receipt.IsUnresolved || receipt.RoutingKey.IsEmpty || string.IsNullOrWhiteSpace(receipt.OperationScope)
            ? throw new InvalidDataException("A range receipt needs a resolved outcome and a complete key identity.")
            : AcorinRangePosition.For(new CacheKey(receipt.OperationScope, WireReader.Utf8.GetString(receipt.RoutingKey.Span)));
    }

    internal bool FitsPlan(int keys, int bytes) => More == (Through != null) && Count >= 0 && Count <= keys && (!More || Count != 0) &&
                                                  Bytes >= 0 && (Count <= 1 || Bytes <= bytes);

    private static RangeBatchFrontier SelectFrontier(RangeTransferIdentity interval, int maximumKeys, int byteBudget, SortedList<AcorinRangePosition, long> page)
    {
        long total = 0;
        for (var i = 0; i < page.Count; i++)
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

    internal readonly struct Bounds
    {
        private readonly AcorinRangePosition? _after;
        private readonly RangeTransferIdentity _interval;
        private readonly AcorinRangePosition? _through;

        internal Bounds(RangeTransferIdentity interval)
        {
            if (!interval.IsValid())
                throw new InvalidDataException("Invalid range batch cursor.");

            _interval = interval;
            _after = Decode(interval.After);
            _through = Decode(interval.Through);
        }

        internal bool Contains(in AcorinRangePosition value) => value.Hash >= _interval.Start && value.Hash < _interval.End &&
                                                                (_after is null || value.CompareTo(_after.Value) > 0) && (_through is null || value.CompareTo(_through.Value) <= 0);

        private static AcorinRangePosition? Decode(HandoffBoundary? cursor) => cursor == null
            ? null
            : AcorinRangePosition.For(
                new CacheKey(WireReader.Utf8.GetString(Convert.FromHexString(cursor.Namespace)), WireReader.Utf8.GetString(Convert.FromHexString(cursor.Key))));
    }
}
