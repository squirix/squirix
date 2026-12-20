using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Transport.Wire;

namespace Squirix.Server.Storage.Replication;

/// <summary>Collects anchored receipts and advances only their original rejection intervals.</summary>
internal static class RangeRetryCollection
{
    internal static bool HasEligible(RangeGroupImage image, RangeTransferReplay replay, long cutoff)
    {
        if (!replay.Matches(image) || replay.Pins(image.Applied.Index))
            return false;

        foreach (var receipt in image.Receipts)
        {
            if (EligibleFloor(image, replay, receipt, cutoff, out _) >= 0)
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

        var floors = (RangeRejectionFloor[])image.Floors.Clone();
        var receipts = new List<GroupIdempotencyRecord>();
        var indices = new int[image.Receipts.Length];
        for (int i = 0; i < image.Receipts.Length; i++)
        {
            var receipt = image.Receipts[i];
            int interval = EligibleFloor(image, replay, receipt, item.CutoffUtcTicks, out long issued);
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
        if (outcomes != null)
        {
            for (int i = 0; i < indices.Length; i++)
            {
                if (indices[i] < 0)
                    outcomes.ForgetCollected(in image.Receipts[i]);
            }
        }

        return next;
    }

    private static int EligibleFloor(RangeGroupImage image, RangeTransferReplay replay, GroupIdempotencyRecord receipt, long cutoff, out long issued)
    {
        issued = OperationFloors.Issued(receipt.OperationId);
        if (issued < 0 || issued > (cutoff - DateTime.UnixEpoch.Ticks) / TimeSpan.TicksPerMillisecond ||
            receipt.CreatedUtc.Ticks > cutoff || receipt.ResolvedUtc is not { } resolved || resolved.Ticks > cutoff)
            return -1;

        ulong hash = RangePartitioner.HashUtf8(receipt.RoutingKey.Span);
        foreach (var owner in image.Owned)
        {
            if (hash < owner.Start || hash >= owner.End)
                continue;

            // Between batches the source still owns the suffix. Keep the parent floor unchanged
            // until the final publish, including when a collision straddles the batch frontier.
            foreach (var record in replay.Participants)
            {
                if (record.Step == RangeTransferStep.Retire && record.Identity.Parent == owner && record.Identity.Through != null)
                    return -1;
            }

            for (int i = 0; i < image.Floors.Length; i++)
            {
                var floor = image.Floors[i];
                if (floor.Start <= hash && hash < floor.End)
                    return floor.Start >= owner.Start && floor.End <= owner.End ? i : -1;
            }

            throw new InvalidDataException("Missing rejection interval for an owned receipt.");
        }

        return -1;
    }
}
