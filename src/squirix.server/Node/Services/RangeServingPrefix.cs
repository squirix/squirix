using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>Local ownership at an applied boundary. This never substitutes for the current leader barrier or ReadIndex.</summary>
internal sealed class RangeServingPrefix
{
    private readonly RangeTransferReplay _replay;

    internal RangeServingPrefix(RangeGroupImage image, RangeTransferReplay? replay = null)
        : this(image, replay, RangeReceiptBudget.Of(image.Receipts))
    {
    }

    private RangeServingPrefix(RangeGroupImage image, RangeTransferReplay? replay, RangeReceiptBudget retained)
    {
        Image = image;
        _replay = replay ?? image.Restore();
        Retained = retained;
        ControlPrefix = this;
    }

    internal RangeReceiptBudget Retained { get; }

    internal RangeReceiptBudget Used => Retained.Add(_replay.Incoming);

    /// <summary>Gets the preceding control boundary for validated data mutations. It cannot authorize reads or changes to frozen state.</summary>
    internal RangeServingPrefix ControlPrefix { get; private init; }

    internal RangeGroupImage Image { get; }

    internal static RangeServingPrefix Recover(Guid cluster, string group, ulong configuration, HandoffLogPosition applied, ReadOnlySpan<byte> bytes)
    {
        var image = RangeGroupImage.Unpack(bytes);
        var invalid = !Guid.TryParseExact(group, "N", out var id) || image.Cluster != cluster || image.Group != id ||
            image.Configuration != configuration || image.Applied != applied;
        return invalid
            ? throw new InvalidDataException("Range ownership does not match the applied group boundary.")
            : new RangeServingPrefix(image);
    }

    internal static bool Inside(RangeTransferIdentity transfer, ulong hash, string cache, string key)
    {
        if (transfer.After == null && transfer.Through == null)
            return true;

        var name = WireReader.Utf8.GetBytes(cache);
        var bytes = WireReader.Utf8.GetBytes(key);
        return (transfer.After == null || Compare(transfer.After) > 0) &&
            (transfer.Through == null || Compare(transfer.Through) <= 0);

        int Compare(HandoffBoundary cursor)
        {
            var other = Convert.FromHexString(cursor.Key);
            return RangeTupleComparer.Compare(
                hash,
                name,
                bytes,
                RangePartitioner.HashUtf8(other),
                Convert.FromHexString(cursor.Namespace),
                other);
        }
    }

    internal bool TryReserve(ReadOnlySpan<byte> firstChunk, out RangeReceiptBudget reservation)
    {
        var pending = _replay.Incoming;
        return RangeRetryCheckpoint.TryMeasureImport(firstChunk, out reservation) &&
            reservation.FitsImports(Image.Imports.Length, pending) && Retained.Add(pending).Add(reservation).Fits();
    }

    internal RangeServingPrefix AfterTransfer(RangeGroupImage image, RangeTransferReplay replay) =>
        ReferenceEquals(image.Receipts, Image.Receipts) ? new RangeServingPrefix(image, replay, Retained) : new RangeServingPrefix(image, replay);

    internal RangeServingPrefix AfterMutation(RangeGroupImage image, RangeTransferReplay replay)
    {
        var retained = Retained;
        if (image.Receipts.Length > Image.Receipts.Length)
            retained = retained.Add(new RangeReceiptBudget(1, RangeRetryCheckpoint.Measure(in image.Receipts[^1])));
        return new RangeServingPrefix(image, replay, retained) { ControlPrefix = ControlPrefix };
    }

    internal bool Matches(Guid cluster, Guid group, ulong configuration, HandoffLogPosition applied) =>
        Image.Cluster == cluster && Image.Group == group && Image.Configuration == configuration && Image.Applied == applied;

    internal bool CanReconfigure(ulong applied, ulong configuration) =>
        Image.Applied.Index == applied && Image.Configuration == configuration && !_replay.Pins(applied);

    internal RangeTransferReplay ForkReplay() => _replay.Fork();

    internal bool Covers(Guid cluster, ulong applied, ulong configuration, ulong term, string cache, string key, ClusterDirectHint? direct = null) =>
        CoversCore(cluster, new HandoffLogPosition(applied, term), configuration, cache, key, false, direct);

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
        CoversCore(cluster, new HandoffLogPosition(applied, term), configuration, cache, key, true);

    internal bool HasSourceFence(string cache, string key)
    {
        var hash = RangePartitioner.Hash(key);
        foreach (var record in _replay.Participants)
        {
            var transfer = record.Identity;
            if (record.Step == RangeTransferStep.Freeze && transfer.Parent.Owner == Image.Group &&
                transfer.Start <= hash && hash < transfer.End && Inside(transfer, hash, cache, key))
                return true;
        }

        return false;
    }

    private bool CoversCore(
        Guid cluster,
        HandoffLogPosition applied,
        ulong configuration,
        string cache,
        string key,
        bool physical,
        ClusterDirectHint? direct = null)
    {
        if (cluster != Image.Cluster || applied.Index != Image.Applied.Index || Image.Applied.Term != applied.Term ||
            configuration != Image.Configuration || string.IsNullOrEmpty(key))
            return false;

        if (direct is { } hint && (hint.Range is not { } stamp || stamp.Cluster != cluster ||
            stamp.Configuration != configuration || hint.Term != applied.Term))
            return false;

        if (Image.Quota != null)
            return Owns(cache, key, physical, direct);

        foreach (var grant in Image.Grants)
        {
            if (string.Equals(grant.Cache, cache, StringComparison.Ordinal))
                return Owns(cache, key, physical, direct);
        }

        return false;
    }

    private bool Owns(string cache, string key, bool physical, ClusterDirectHint? direct)
    {
        var hash = RangePartitioner.Hash(key);
        if (!physical && _replay.GeometryBlocks(hash, (UInt128)hash + 1))
            return false;
        foreach (var record in _replay.Participants)
        {
            var transfer = record.Identity;
            if (record.Step == RangeTransferStep.Publish && transfer.Through != null &&
                hash >= transfer.Start && hash < transfer.End && !_replay.IsClosed(transfer) &&
                Inside(transfer, hash, cache, key))
            {
                return direct == null || (direct is { Range: { } overlay } expected && overlay.Attempt == transfer.Attempt &&
                    overlay.RangeId == transfer.Parent.Id && expected.Epoch == transfer.Parent.Epoch);
            }
        }

        return OwnsRoute(hash, cache, key, direct);
    }

    private bool OwnsRoute(ulong hash, string cache, string key, ClusterDirectHint? direct)
    {
        foreach (var route in Image.Owned)
        {
            if (hash < route.Start || hash >= route.End)
                continue;

            var stale = direct is { } hint &&
                (hint.Range is not { } stamp || stamp.Attempt != Guid.Empty || stamp.RangeId != route.Id || hint.Epoch != route.Epoch);
            return !stale && !IsFenced(in route, hash, cache, key);
        }

        return false;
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
}
