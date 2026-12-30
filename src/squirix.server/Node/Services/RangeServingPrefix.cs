using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>Local ownership at an applied boundary. This never substitutes for the current leader barrier or ReadIndex.</summary>
internal sealed class RangeServingPrefix
{
    private readonly DateTime _latestDecision;
    private readonly RangeTransferReplay _replay;

    internal RangeServingPrefix(RangeGroupImage image, RangeTransferReplay? replay = null)
        : this(image, replay, RangeReceiptBudget.Of(image.Receipts), LatestDecision(image.Receipts))
    {
    }

    private RangeServingPrefix(RangeGroupImage image, RangeTransferReplay? replay, RangeReceiptBudget retained, DateTime latestDecision)
    {
        Image = image;
        _latestDecision = latestDecision;
        _replay = replay ?? image.Restore();
        Retained = retained;
        ControlPrefix = this;
    }

    /// <summary>Gets the preceding control boundary for validated data mutations. It cannot authorize reads or changes to frozen state.</summary>
    internal RangeServingPrefix ControlPrefix { get; private init; }

    internal RangeGroupImage Image { get; }

    internal RangeReceiptBudget Retained { get; }

    internal RangeReceiptBudget Used => Retained.Add(_replay.Incoming);

    internal static bool Inside(RangeTransferIdentity transfer, ulong hash, string cache, string key)
    {
        if (hash < transfer.Start || hash >= transfer.End)
            return false;

        if (transfer.After == null && transfer.Through == null)
            return true;

        var name = WireReader.Utf8.GetBytes(cache);
        var bytes = WireReader.Utf8.GetBytes(key);
        return (transfer.After == null || Compare(transfer.After) > 0) && (transfer.Through == null || Compare(transfer.Through) <= 0);

        int Compare(HandoffBoundary cursor)
        {
            var other = Convert.FromHexString(cursor.Key);
            return RangeTupleComparer.Compare(hash, name, bytes, RangePartitioner.HashUtf8(other), Convert.FromHexString(cursor.Namespace), other);
        }
    }

    internal static RangeServingPrefix Recover(Guid cluster, string group, ulong configuration, HandoffLogPosition applied, ReadOnlySpan<byte> bytes)
    {
        var image = RangeGroupImage.Unpack(bytes);
        var invalid = !Guid.TryParseExact(group, "N", out var id) || image.Cluster != cluster || image.Group != id || image.Configuration != configuration ||
                      image.Applied != applied;
        return invalid ? throw new InvalidDataException("Range ownership does not match the applied group boundary.") : new RangeServingPrefix(image);
    }

    internal RangeServingPrefix AfterMutation(RangeGroupImage image, RangeTransferReplay replay)
    {
        var retained = Retained;
        var latest = _latestDecision;
        if (image.Receipts.Length > Image.Receipts.Length)
        {
            retained = retained.Add(new RangeReceiptBudget(1, RangeRetryCheckpoint.Measure(in image.Receipts[^1])));
            if (image.Receipts[^1].CreatedUtc > latest)
                latest = image.Receipts[^1].CreatedUtc;
        }

        return new RangeServingPrefix(image, replay, retained, latest) { ControlPrefix = ControlPrefix };
    }

    internal RangeServingPrefix AfterTransfer(RangeGroupImage image, RangeTransferReplay replay) => ReferenceEquals(image.Receipts, Image.Receipts)
        ? new RangeServingPrefix(image, replay, Retained, _latestDecision)
        : new RangeServingPrefix(image, replay);

    internal bool CanReconfigure(ulong applied, ulong configuration) => Image.Applied.Index == applied && Image.Configuration == configuration && !_replay.Pins(applied);

    internal bool Covers(Guid cluster, ulong applied, ulong configuration, ulong term, string cache, string key, ClusterDirectHint? direct = null) =>
        Covers(cluster, new HandoffLogPosition(applied, term), configuration, cache, key, direct, null);

    internal bool Covers(
        Guid cluster,
        HandoffLogPosition applied,
        ulong configuration,
        string cache,
        string key,
        ClusterDirectHint? direct,
        CatalogCheckpoint? catalog)
    {
        var matches = direct == null || (direct is { Range: { } stamp } hint && stamp.Cluster == cluster && stamp.Configuration == configuration && hint.Term == applied.Term);
        return matches && CoversBoundary(cluster, applied, configuration, cache, key) && Owns(cache, key, false, direct, catalog);
    }

    /// <summary>
    /// A geometry barrier suspends serving without transferring the physical data to a different group.
    /// Only the replica snapshot sender and installer may walk that data while the barrier is active.
    /// </summary>
    /// <param name="cluster">The cluster identifier.</param>
    /// <param name="applied">The applied log position.</param>
    /// <param name="configuration">The expected membership configuration.</param>
    /// <param name="term">The Raft term observed for the group.</param>
    /// <param name="cache">The cache being inspected.</param>
    /// <param name="key">The cache key.</param>
    /// <returns>Whether the evidence covers the physical state.</returns>
    internal bool CoversPhysical(Guid cluster, ulong applied, ulong configuration, ulong term, string cache, string key) =>
        CoversBoundary(cluster, new HandoffLogPosition(applied, term), configuration, cache, key) && Owns(cache, key, true, null, null);

    internal RangeTransferReplay ForkReplay() => _replay.Fork();

    internal NodeCacheEntry<StoredValue> ForDeadlineRead(NodeCacheEntry<StoredValue> entry, DateTime now)
    {
        if (entry.ExpiresUtc is not { } deadline || deadline <= now)
            return entry;

        var millisecond = now.Ticks - (now.Ticks % TimeSpan.TicksPerMillisecond);
        if (millisecond >= _latestDecision.Ticks)
            return entry;

        // A quorum can start a relative TTL ahead of the leader clock. Only the decision
        // that wrote this version can bound its reported lifetime, never a later operation.
        var decision = DecisionTime(entry.CurrentVersion);
        if (decision.Ticks <= millisecond || decision >= deadline)
            return entry;

        var start = JournalEntryExpirationMaterializer.PinToJournalPrecision(decision).GetValueOrDefault();
        return entry.WithDecisionTime(start < deadline ? start : decision);
    }

    internal bool HasSourceFence(string cache, string key)
    {
        var hash = RangePartitioner.Hash(key);
        foreach (var record in _replay.Participants)
        {
            var transfer = record.Identity;
            if (record.Step == RangeTransferStep.Freeze && transfer.Parent.Owner == Image.Group && transfer.Start <= hash && hash < transfer.End &&
                Inside(transfer, hash, cache, key))
                return true;
        }

        return false;
    }

    internal bool Matches(Guid cluster, Guid group, ulong configuration, HandoffLogPosition applied) =>
        Image.Cluster == cluster && Image.Group == group && Image.Configuration == configuration && Image.Applied == applied;

    internal bool TryReserve(ReadOnlySpan<byte> firstChunk, out RangeReceiptBudget reservation)
    {
        var pending = _replay.Incoming;
        return RangeRetryCheckpoint.TryMeasureImport(firstChunk, out reservation) && reservation.FitsImports(Image.Imports.Length, pending) &&
               Retained.Add(pending).Add(reservation).Fits();
    }

    private static DateTime LatestDecision(ReadOnlySpan<GroupIdempotencyRecord> receipts)
    {
        var latest = DateTime.MinValue;
        foreach (ref readonly var receipt in receipts)
        {
            if (receipt.CreatedUtc > latest)
                latest = receipt.CreatedUtc;
        }

        return latest;
    }

    private bool CoversBoundary(Guid cluster, HandoffLogPosition applied, ulong configuration, string cache, string key)
    {
        if (cluster != Image.Cluster || applied != Image.Applied || configuration != Image.Configuration || string.IsNullOrEmpty(key))
            return false;

        if (Image.Quota != null)
            return true;

        foreach (var grant in Image.Grants)
        {
            if (string.Equals(grant.Cache, cache, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    private DateTime DecisionTime(in ReplicaEntryOrigin origin)
    {
        var receipts = Image.Receipts;
        if (Image.Imports.Length != 0)
        {
            // Imported receipts retain the source log index, interleaved with local indexes.
            for (var i = receipts.Length - 1; i >= 0; i--)
            {
                if (receipts[i].LogIndex == origin.Index && ReceiptGroup(i) == origin.Group)
                    return receipts[i].CreatedUtc;
            }

            return default;
        }

        if (origin.Group != Image.Group)
            return default;

        // Local receipts are appended in log order. Collection preserves that order.
        var low = 0;
        var high = receipts.Length - 1;
        while (low <= high)
        {
            var middle = low + ((high - low) / 2);
            ref readonly var receipt = ref receipts[middle];
            if (receipt.LogIndex == origin.Index)
                return receipt.CreatedUtc;
            if (receipt.LogIndex < origin.Index)
                low = middle + 1;
            else
                high = middle - 1;
        }

        return default;
    }

    private bool IsFenced(in RangeRoute route, ulong hash, string cache, string key)
    {
        foreach (var record in _replay.Participants)
        {
            var transfer = record.Identity;
            if (transfer.Start > hash || hash >= transfer.End)
                continue;

            if (transfer.Parent.Owner == Image.Group)
            {
                if (transfer.Parent != route || record.Step == RangeTransferStep.ReleaseFence)
                    continue;
            }
            else if (record.Step is RangeTransferStep.Abort or RangeTransferStep.Publish)
            {
                continue;
            }

            if (Inside(transfer, hash, cache, key))
                return true;
        }

        return false;
    }

    private bool Owns(string cache, string key, bool physical, ClusterDirectHint? direct, CatalogCheckpoint? catalog)
    {
        var hash = RangePartitioner.Hash(key);
        if (!physical && _replay.GeometryBlocks(hash, (UInt128)hash + 1))
            return false;
        foreach (var record in _replay.Participants)
        {
            var transfer = record.Identity;
            if (record.Step == RangeTransferStep.Publish && transfer.Through != null && hash >= transfer.Start && hash < transfer.End && !_replay.IsClosed(transfer) &&
                Inside(transfer, hash, cache, key))
            {
                return direct == null || (direct is { Range: { } overlay } expected && overlay.Attempt == transfer.Attempt && overlay.RangeId == transfer.Parent.Id &&
                                          expected.Epoch == transfer.Parent.Epoch);
            }
        }

        return OwnsRoute(hash, cache, key, direct, catalog);
    }

    private Guid ReceiptGroup(int index)
    {
        foreach (var import in Image.Imports)
        {
            if (import.Receipt == index)
                return import.Source;
        }

        return Image.Group;
    }

    private bool OwnsRoute(ulong hash, string cache, string key, ClusterDirectHint? direct, CatalogCheckpoint? catalog)
    {
        foreach (var route in Image.Owned)
        {
            if (hash < route.Start || hash >= route.End)
                continue;

            if (direct is { } hint)
            {
                var exact = hint.Range is { } stamp && stamp.Attempt == Guid.Empty && stamp.RangeId == route.Id && hint.Epoch == route.Epoch;
                if (!exact && !RangeHandoffProof.MatchesRetainedChild(catalog, _replay, in route, hash, in hint))
                    return false;
            }

            return !IsFenced(in route, hash, cache, key);
        }

        return false;
    }
}
