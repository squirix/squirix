using System;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Local ownership at an applied boundary. This never substitutes for the current leader barrier or ReadIndex.</summary>
internal sealed class RangeServingPrefix
{
    private readonly RangeGroupImage _image;
    private readonly RangeTransferReplay _replay;

    internal RangeServingPrefix(RangeGroupImage image, RangeTransferReplay? replay = null)
        : this(image, replay, RangeReceiptBudget.Of(image.Receipts))
    {
    }

    private RangeServingPrefix(RangeGroupImage image, RangeTransferReplay? replay, RangeReceiptBudget retained)
    {
        _image = image;
        _replay = replay ?? image.Restore();
        Retained = retained;
        ControlPrefix = this;
    }

    internal RangeReceiptBudget Retained { get; }

    internal RangeReceiptBudget Used => Retained.Add(_replay.Incoming);

    internal bool TryReserve(ReadOnlySpan<byte> firstChunk, out RangeReceiptBudget reservation)
    {
        var pending = _replay.Incoming;
        return RangeRetryCheckpoint.TryMeasureImport(firstChunk, out reservation) &&
            reservation.FitsImports(_image.Imports.Length, pending) && Retained.Add(pending).Add(reservation).Fits();
    }

    internal RangeServingPrefix AfterTransfer(RangeGroupImage image, RangeTransferReplay replay) =>
        ReferenceEquals(image.Receipts, _image.Receipts) ? new(image, replay, Retained) : new(image, replay);

    // Only validated data mutations may inherit the preceding control boundary. They cannot
    // change frozen keys, their receipts, grants or floors. Never use this for serving reads.
    internal RangeServingPrefix ControlPrefix { get; private init; }

    internal RangeServingPrefix AfterMutation(RangeGroupImage image, RangeTransferReplay replay)
    {
        var retained = Retained;
        if (image.Receipts.Length > _image.Receipts.Length)
            retained = retained.Add(new(1, RangeRetryCheckpoint.Measure(in image.Receipts[^1])));
        return new RangeServingPrefix(image, replay, retained) { ControlPrefix = this.ControlPrefix };
    }

    internal RangeGroupImage Image => _image;

    internal static RangeServingPrefix Recover(Guid cluster, string group, ulong configuration, HandoffLogPosition applied, ReadOnlySpan<byte> bytes)
    {
        var image = RangeGroupImage.Unpack(bytes);
        if (!Guid.TryParseExact(group, "N", out var id) || image.Cluster != cluster || image.Group != id ||
            image.Configuration != configuration || image.Applied != applied)
            throw new InvalidDataException("Range ownership does not match the applied group boundary.");

        return new RangeServingPrefix(image);
    }

    internal bool Matches(Guid cluster, Guid group, ulong configuration, HandoffLogPosition applied) =>
        _image.Cluster == cluster && _image.Group == group && _image.Configuration == configuration && _image.Applied == applied;

    internal bool CanReconfigure(ulong applied, ulong configuration) =>
        _image.Applied.Index == applied && _image.Configuration == configuration && !_replay.Pins(applied);

    internal RangeTransferReplay ForkReplay() => _replay.Fork();

    internal bool Covers(Guid cluster, ulong applied, ulong configuration, ulong term, string cache, string key, ClusterDirectHint? direct = null) =>
        CoversCore(cluster, applied, configuration, term, cache, key, physical: false, direct);

    // A geometry barrier suspends serving without transferring the physical data to a different group.
    // Only the replica snapshot sender and installer may walk that data while the barrier is active.
    internal bool CoversPhysical(Guid cluster, ulong applied, ulong configuration, ulong term, string cache, string key) =>
        CoversCore(cluster, applied, configuration, term, cache, key, physical: true);

    private bool CoversCore(Guid cluster, ulong applied, ulong configuration, ulong term, string cache, string key, bool physical,
        ClusterDirectHint? direct = null)
    {
        if (cluster != _image.Cluster || applied != _image.Applied.Index || _image.Applied.Term != term ||
            configuration != _image.Configuration || string.IsNullOrEmpty(key))
            return false;

        if (direct is { } hint && (hint.Range is not { } stamp || stamp.Cluster != cluster ||
            stamp.Configuration != configuration || hint.Term != term))
            return false;

        if (_image.Quota != null)
            return Owns(cache, key, physical, direct);

        foreach (var grant in _image.Grants)
        {
            if (grant.Cache == cache)
                return Owns(cache, key, physical, direct);
        }

        return false;
    }

    internal bool HasSourceFence(string cache, string key)
    {
        var hash = RangePartitioner.Hash(key);
        foreach (var record in _replay.Participants)
        {
            var transfer = record.Identity;
            if (record.Step == RangeTransferStep.Freeze && transfer.Parent.Owner == _image.Group &&
                transfer.Start <= hash && hash < transfer.End && Inside(transfer, hash, cache, key))
                return true;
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
                return direct == null || (direct is { Range: { } overlay } expected && overlay.Attempt == transfer.Attempt &&
                    overlay.RangeId == transfer.Parent.Id && expected.Epoch == transfer.Parent.Epoch);
        }

        foreach (var route in _image.Owned)
        {
            if (hash < route.Start || hash >= route.End)
                continue;

            if (direct is { } hint && (hint.Range is not { } stamp || stamp.Attempt != Guid.Empty || stamp.RangeId != route.Id || hint.Epoch != route.Epoch))
                return false;

            foreach (var record in _replay.Participants)
            {
                var transfer = record.Identity;
                if (transfer.Start > hash || hash >= transfer.End)
                    continue;

                if (transfer.Parent.Owner == _image.Group)
                {
                    if (transfer.Parent != route || record.Step == RangeTransferStep.ReleaseFence)
                        continue;
                }
                else if (record.Step is RangeTransferStep.Abort or RangeTransferStep.Publish)
                {
                    continue;
                }

                if (Inside(transfer, hash, cache, key))
                    return false;
            }

            return true;
        }

        return false;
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
            return RangeTupleComparer.Compare(hash, name, bytes,
                RangePartitioner.HashUtf8(other), Convert.FromHexString(cursor.Namespace), other);
        }
    }
}
