using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>A prefix changes data authority while retaining the parent geometry until the final publication.</summary>
internal static class RangeBatchLedger
{
    internal static bool CanContinue(RangeCatalogMetadata metadata, RangeChange change)
    {
        HandoffBoundary? previous = null;
        foreach (var overlay in metadata.Overlays)
            foreach (var parent in change.Parents)
            {
                if (parent.Id != overlay.Parent)
                    continue;
                if (!change.IsTransfer || overlay.Plan != change.Plan || overlay.Target != change.Successors[0].Owner || overlay.SourceConfig != change.SourceConfiguration ||
                    overlay.TargetConfig != change.TargetConfiguration)
                    return false;
                previous = HandoffBoundary.FromKey(overlay.Namespace, WireReader.Utf8.GetBytes(overlay.Key));
            }

        return change.After == previous;
    }

    internal static bool FollowsReleased(RangeCatalogMetadata metadata, RangeChange change, HandoffLogPosition? barrier, HandoffLogPosition? ready)
    {
        if (change.After == null)
            return true;

        foreach (var item in metadata.Decisions)
        {
            if (item.Change.Plan == change.Plan && item.Change.Parents[0] == change.Parents[0] && item.Change.Through == change.After && item.Published != 0 &&
                item.Released != 0 && barrier is { } source && source.Follows(item.Cleanup!.Value) && ready is { } target && target.Follows(item.Applied!.Value))
                return true;
        }

        return false;
    }

    internal static RangeCatalogOverlay Overlay(RangeDecision record)
    {
        var change = record.Change;
        var parent = change.Parents[0];
        var cursor = change.Through!;
        return new RangeCatalogOverlay(
            parent.Id,
            parent.Epoch,
            parent.Owner,
            change.Successors[0].Owner,
            change.Plan,
            change.Attempt,
            change.SourceConfiguration,
            change.TargetConfiguration,
            record.Decision,
            record.Barrier!.Value.Index,
            record.Ready!.Value.Index,
            record.Applied!.Value.Index,
            record.Digest!,
            WireReader.Utf8.GetString(Convert.FromHexString(cursor.Namespace)),
            WireReader.Utf8.GetString(Convert.FromHexString(cursor.Key)));
    }

    internal static bool ValidBounds(RangeChange change)
    {
        if (change.After == null && change.Through == null)
            return true;
        if (!change.IsTransfer)
            return false;

        try
        {
            var parent = change.Parents[0];
            var prior = Hash(change.After, in parent);
            var end = Hash(change.Through, in parent);
            return change.After == null || change.Through == null || prior < end || (prior == end && HandoffBoundary.Compare(change.After, change.Through) < 0);
        }
        catch (Exception error) when (error is InvalidDataException or ArgumentException or FormatException)
        {
            return false;
        }
    }

    internal static void Validate(RangeCatalogState ranges)
    {
        var cursors = new Dictionary<Guid, RangeDecision>();
        var published = 0;
        foreach (var item in ranges.Metadata.Decisions)
        {
            var change = item.Change;
            if (!change.IsTransfer)
                continue;
            var id = change.Parents[0].Id;
            _ = cursors.TryGetValue(id, out var previous);
            ValidatePredecessor(item, previous);

            if (item.Published == 0)
                continue;
            if (change.Through == null)
            {
                _ = cursors.Remove(id);
                continue;
            }

            cursors[id] = item;
            if (!ranges.Metadata.Retired.Contains(id))
            {
                if (!ranges.Metadata.Overlays.Contains(Overlay(item)))
                    throw new InvalidDataException("Published batch lost its exact authority overlay.");
                published++;
            }
        }

        ValidateOverlays(ranges, cursors, published);
    }

    private static ulong Hash(HandoffBoundary? cursor, in RangeRoute parent)
    {
        if (cursor == null)
            return 0;
        if (!cursor.IsValid() || cursor.Namespace.Length is 0 or > 6144 || cursor.Key.Length is 0 or > 6144)
            throw new InvalidDataException("Invalid range batch cursor.");

        _ = WireReader.Utf8.GetCharCount(Convert.FromHexString(cursor.Namespace));
        var hash = RangePartitioner.HashUtf8(Convert.FromHexString(cursor.Key));
        return hash >= parent.Start && hash < parent.End ? hash : throw new InvalidDataException("Cursor outside parent.");
    }

    private static void ValidateOverlays(RangeCatalogState ranges, Dictionary<Guid, RangeDecision> cursors, int published)
    {
        foreach (var parent in cursors.Keys)
        {
            if (ranges.Metadata.Retired.Contains(parent))
                throw new InvalidDataException("A retired prefix has no final decision.");
        }

        if (published != ranges.Metadata.Overlays.Length)
            throw new InvalidDataException("A range overlay has no published decision.");
    }

    private static void ValidatePredecessor(RangeDecision item, RangeDecision? previous)
    {
        var change = item.Change;
        if (change.After != previous?.Change.Through || (previous != null && (previous.Released == 0 || previous.Released >= item.Reservation ||
                                                                              change.Plan != previous.Change.Plan || change.Parents[0] != previous.Change.Parents[0] ||
                                                                              change.SourceConfiguration != previous.Change.SourceConfiguration ||
                                                                              change.TargetConfiguration != previous.Change.TargetConfiguration ||
                                                                              change.Successors[0].Owner != previous.Change.Successors[0].Owner ||
                                                                              (item.Barrier is { } barrier && !barrier.Follows(previous.Cleanup!.Value)) ||
                                                                              (item.Ready is { } ready && !ready.Follows(previous.Applied!.Value)))))
            throw new InvalidDataException("Range prefix does not continue its exact released predecessor.");
    }
}
