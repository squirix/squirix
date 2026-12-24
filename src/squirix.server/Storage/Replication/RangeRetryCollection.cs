using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Storage.Replication;

/// <summary>Collects anchored receipts and advances only their original rejection intervals.</summary>
internal static class RangeRetryCollection
{
    /// <summary>Proposal scheduling only. Replicas always apply the full committed cutoff.</summary>
    private const int BatchSize = 8;
    private const long MaxDelay = 5 * TimeSpan.TicksPerSecond;

    internal static bool HasEligible(
        RangeGroupImage image, RangeTransferReplay replay, long cutoff, Guid previousBatch = default, RangeReceiptBudget? ordinaryWrite = null)
    {
        if (!replay.Matches(image) || replay.Pins(image.Applied.Index))
            return false;

        var cut = Boundary(image, replay, previousBatch);
        var floors = BoundFloors(image, cut);
        var batch = ordinaryWrite is { } used && previousBatch == Guid.Empty &&
            used.Fits(RangeReceiptBudget.MaximumBytes / 2, RangeReceiptBudget.MaximumCount / 2);
        var count = 0;
        foreach (var receipt in image.Receipts)
        {
            if (EligibleFloor(image, replay, in receipt, cutoff, cut, floors, out _) < 0)
                continue;

            if (!batch || ++count >= BatchSize || receipt.ResolvedUtc!.Value.Ticks <= cutoff - MaxDelay)
                return true;
        }

        return false;
    }

    internal static RangeGroupImage Apply(RangeGroupImage image, RangeTransferReplay replay, RangeRetryRecord item, GroupIdempotencyState? outcomes)
    {
        if (item.Cluster != image.Cluster || item.Group != image.Group || item.Configuration != image.Configuration ||
            item.Position.Index != image.Applied.Index + 1 || !item.Position.Follows(image.Applied) ||
            !replay.Matches(image) || replay.Pins(image.Applied.Index))
            throw new InvalidDataException("Receipt collection requires an unpinned predecessor in this group configuration.");

        var cut = Boundary(image, replay, item.PreviousBatch);
        var floors = BoundFloors(image, cut);
        if (ReferenceEquals(image.Floors, floors))
            floors = [.. floors];
        var receipts = new List<GroupIdempotencyRecord>();
        var indices = new int[image.Receipts.Length];
        for (var i = 0; i < image.Receipts.Length; i++)
        {
            var receipt = image.Receipts[i];
            var interval = EligibleFloor(image, replay, in receipt, item.CutoffUtcTicks, cut, floors, out var issued);
            if (interval < 0)
            {
                indices[i] = receipts.Count;
                receipts.Add(receipt);
                continue;
            }

            indices[i] = -1;
            var floor = floors[interval];
            floors[interval] = floor with { Issued = Math.Max(issued, floor.Issued) };
        }

        if (receipts.Count == indices.Length)
            throw new InvalidDataException("Receipt collection has no eligible records.");

        var imports = new List<RangeReceiptImport>();
        foreach (var import in image.Imports)
        {
            if (indices[import.Receipt] >= 0)
                imports.Add(import with { Receipt = indices[import.Receipt] });
        }

        var next = image with { Applied = item.Position, Floors = floors, Receipts = [.. receipts], Imports = [.. imports] };
        replay.CompletePrefix(item.Position);
        ForgetCollected(image, outcomes, indices);

        return next;
    }

    private static void ForgetCollected(RangeGroupImage image, GroupIdempotencyState? outcomes, int[] indices)
    {
        if (outcomes != null)
        {
            for (var i = 0; i < indices.Length; i++)
            {
                if (indices[i] < 0)
                    outcomes.ForgetCollected(in image.Receipts[i]);
            }
        }
    }

    private static Cut? Boundary(RangeGroupImage image, RangeTransferReplay replay, Guid previous)
    {
        if (previous == Guid.Empty)
            return null;

        var record = replay.Latest(previous);
        if (record == null || record.Step is not (RangeTransferStep.Publish or RangeTransferStep.Retire) ||
            record.Identity.Through is not { } cursor || record.Group != image.Group)
            throw new InvalidDataException("A continuation requires its completed local batch.");

        foreach (var later in replay.Participants)
        {
            if (later.Identity.Parent == record.Identity.Parent && later.Position.Index > record.Position.Index &&
                later.Step is RangeTransferStep.Publish or RangeTransferStep.Retire)
                throw new InvalidDataException("Receipt collection names a superseded batch boundary.");
        }

        var key = Convert.FromHexString(cursor.Key);
        return new Cut(record.Identity, RangePartitioner.HashUtf8(key), Convert.FromHexString(cursor.Namespace), key);
    }

    /// <summary>
    /// Both groups can retain different tuples of the same hash. Never extend a new cutoff
    /// across the cursor into a neighboring hash or across an older interval boundary.
    /// </summary>
    /// <param name="image">The range image.</param>
    /// <param name="cut">The boundary between the child ranges.</param>
    /// <returns>The rejection floors for the selected interval.</returns>
    private static RangeRejectionFloor[] BoundFloors(RangeGroupImage image, Cut? cut)
    {
        if (cut is not { } boundary)
            return image.Floors;

        var result = new List<RangeRejectionFloor>(image.Floors.Length + 2);
        var hash = boundary.Hash;
        foreach (var floor in image.Floors)
        {
            if (hash < floor.Start || hash >= floor.End)
            {
                result.Add(floor);
                continue;
            }

            if (floor.Start < hash)
                result.Add(floor with { End = hash });
            result.Add(floor with { Start = hash, End = (UInt128)hash + 1 });
            if ((UInt128)hash + 1 < floor.End)
                result.Add(floor with { Start = hash + 1 });
        }

        return [.. result];
    }

    private static int EligibleFloor(
        RangeGroupImage image,
        RangeTransferReplay replay,
        in GroupIdempotencyRecord receipt,
        long cutoff,
        Cut? cut,
        RangeRejectionFloor[] floors,
        out long issued)
    {
        issued = RangeRejectionFloor.IssuedAt(receipt.OperationId);
        if (issued < 0 || issued > (cutoff - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMillisecond ||
            receipt.CreatedUtc.Ticks > cutoff || receipt.ResolvedUtc is not { } resolved || resolved.Ticks > cutoff)
            return -1;

        var hash = RangePartitioner.HashUtf8(receipt.RoutingKey.Span);
        if (cut is { } boundary && hash >= boundary.Identity.Start && hash < boundary.Identity.End)
        {
            var moved = hash < boundary.Hash || (hash == boundary.Hash &&
                RangeTupleComparer.Compare(
                    hash,
                    WireReader.Utf8.GetBytes(receipt.OperationScope),
                    receipt.RoutingKey.Span,
                    hash,
                    boundary.Name,
                    boundary.Key) <= 0);
            return moved == (image.Group == boundary.Identity.Target)
                ? Find(floors, hash, boundary.Identity.Start, boundary.Identity.End)
                : -1;
        }

        return FindOwnedFloor(image, replay, floors, hash);
    }

    private static int FindOwnedFloor(RangeGroupImage image, RangeTransferReplay replay, RangeRejectionFloor[] floors, ulong hash)
    {
        foreach (var owner in image.Owned)
        {
            if (hash < owner.Start || hash >= owner.End)
                continue;

            // Ordinary collection cannot infer which side of a partial bucket to advance.
            foreach (var record in replay.Participants)
            {
                if (record.Step == RangeTransferStep.Retire && record.Identity.Parent == owner && record.Identity.Through != null)
                    return -1;
            }

            return Find(floors, hash, owner.Start, owner.End);
        }

        return -1;
    }

    private static int Find(RangeRejectionFloor[] floors, ulong hash, ulong start, UInt128 end)
    {
        var low = 0;
        var high = floors.Length;
        while (low < high)
        {
            var i = low + ((high - low) / 2);
            var floor = floors[i];
            if (hash < floor.Start)
                high = i;
            else if (hash >= floor.End)
                low = i + 1;
            else
                return floor.Start >= start && floor.End <= end ? i : -1;
        }

        throw new InvalidDataException("Missing rejection interval for an owned receipt.");
    }

    private readonly record struct Cut(RangeTransferIdentity Identity, ulong Hash, byte[] Name, byte[] Key);
}
