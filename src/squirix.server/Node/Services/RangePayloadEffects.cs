using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>Projects retry evidence at the exact local WAL position of an activation or retirement.</summary>
internal static class RangePayloadEffects
{
    internal static RangeGroupImage Import(RangeGroupImage image, RangeTransferRecord activation, RangeTransferPayloadResult payload) =>
        Import(image, activation, payload, image.Restore());

    internal static RangeGroupImage Import(RangeGroupImage image, RangeTransferRecord activation, RangeTransferPayloadResult payload, RangeTransferReplay replay)
    {
        RequireApplied(image, activation, RangeTransferStep.Activate, replay);
        var interval = activation.Identity;
        var bounds = new RangeBatchFrontier.Bounds(interval);
        if (image.Quota is { } quota)
        {
            foreach (var source in payload.SourceGrants)
                image = quota.Materialize(image, source.Cache);
        }

        var policies = CheckPolicies(image, payload.SourceGrants);
        image = RangeOccupiedCharges.Credit(image, activation, payload);
        var floors = MergeFloors(image.Floors, payload.Floors, interval, replay);
        var receipts = new List<GroupIdempotencyRecord>(image.Receipts);
        var imports = new List<RangeReceiptImport>(image.Imports);
        var known = new Dictionary<(string, string), int>();
        for (var i = 0; i < receipts.Count; i++)
        {
            if (!known.TryAdd((receipts[i].OperationScope, receipts[i].OperationId), i))
                throw new InvalidDataException("Duplicate receipt in the target range.");
        }

        var incoming = new HashSet<(string, string)>();
        foreach (var receipt in payload.Receipts)
        {
            var id = (receipt.OperationScope, receipt.OperationId);
            var position = new HandoffLogPosition(receipt.LogIndex, receipt.Term);
            if (!incoming.Add(id) || !position.IsValid() || !activation.Freeze.Follows(in position) || !policies.Contains(receipt.OperationScope) ||
                !bounds.Contains(RangeBatchFrontier.ReceiptPosition(in receipt)))
                throw new InvalidDataException("Receipt has no matching source generation or namespace policy.");

            if (known.TryGetValue(id, out var index))
            {
                if (!SameOutcome(receipts[index], in receipt))
                    throw new InvalidDataException("Conflicting retained outcome for one client operation.");

                continue;
            }

            imports.Add(new RangeReceiptImport(receipts.Count, interval.Attempt, interval.Parent.Owner, activation.Position));
            receipts.Add(receipt);
        }

        return image with { Floors = floors, Receipts = [.. receipts], Imports = [.. imports] };
    }

    internal static RangeGroupImage Retire(RangeGroupImage image, RangeTransferRecord retirement) => Retire(image, retirement, image.Restore());

    internal static RangeGroupImage Retire(RangeGroupImage image, RangeTransferRecord retirement, RangeTransferReplay replay, GroupIdempotencyState? outcomes = null)
    {
        RequireApplied(image, retirement, RangeTransferStep.Retire, replay);
        var bounds = new RangeBatchFrontier.Bounds(retirement.Identity);
        var origins = new Dictionary<int, RangeReceiptImport>();
        foreach (var import in image.Imports)
            origins.Add(import.Receipt, import);

        var receipts = new List<GroupIdempotencyRecord>();
        var imports = new List<RangeReceiptImport>();
        for (var i = 0; i < image.Receipts.Length; i++)
        {
            var receipt = image.Receipts[i];
            var imported = origins.TryGetValue(i, out var origin);
            var position = imported ? origin.Activation : new HandoffLogPosition(receipt.LogIndex, receipt.Term);
            if (retirement.Freeze.Follows(in position) && bounds.Contains(RangeBatchFrontier.ReceiptPosition(in receipt)))
            {
                outcomes?.ForgetCollected(in receipt);
                continue;
            }

            if (imported)
                imports.Add(origin with { Receipt = receipts.Count });
            receipts.Add(receipt);
        }

        // Floors remain durable rejection evidence, including for the portion not yet moved.
        return image with { Receipts = [.. receipts], Imports = [.. imports] };
    }

    private static HashSet<string> CheckPolicies(RangeGroupImage image, RangeFreezeGrant[] source)
    {
        var local = new Dictionary<string, RangeGrantState>(StringComparer.Ordinal);
        foreach (var grant in image.Grants)
            local.Add(grant.Cache, grant);

        var policies = new HashSet<string>(StringComparer.Ordinal);
        foreach (var grant in source)
        {
            if (!policies.Add(grant.Cache) || !local.TryGetValue(grant.Cache, out var target) || grant.Configuration == 0 || target.Configuration != grant.Configuration ||
                (grant.Capacity <= 0 && image.Quota?.Limit != 0) || target.Capacity != grant.Capacity || grant.Units < 0 || grant.Units > grant.Capacity ||
                (grant.Units != 0 && image.Quota is not { Limit: > 0 }))
                throw new InvalidDataException("Source and target namespace policies differ.");
        }

        return policies;
    }

    private static bool HasPredecessor(RangeTransferReplay replay, RangeTransferIdentity interval)
    {
        foreach (var record in replay.Participants)
        {
            if (record.Step == RangeTransferStep.Publish && record.Identity.Parent == interval.Parent && record.Identity.Plan == interval.Plan &&
                record.Identity.Target == interval.Target && record.Identity.TargetConfiguration == interval.TargetConfiguration &&
                record.Identity.SourceConfiguration == interval.SourceConfiguration && record.Identity.Through == interval.After && !replay.IsClosed(interval))
                return true;
        }

        return false;
    }

    private static RangeRejectionFloor[] MergeFloors(RangeRejectionFloor[] local, RangeRejectionFloor[] incoming, RangeTransferIdentity interval, RangeTransferReplay replay)
    {
        if (!RangeRejectionFloor.Covers(incoming, interval.Start, interval.End) || incoming[0].Start != interval.Start || incoming[^1].End != interval.End)
            throw new InvalidDataException("Incomplete source retry floor coverage.");

        // A tuple cursor can bisect a hash bucket whose two participants collected independently.
        var start = interval.After == null ? interval.Start : RangePartitioner.HashUtf8(Convert.FromHexString(interval.After.Key));
        var end = interval.Through == null ? interval.End : (UInt128)RangePartitioner.HashUtf8(Convert.FromHexString(interval.Through.Key)) + 1;
        incoming = RangeRejectionFloor.Slice(incoming, start, end);
        var continuing = interval.After != null && HasPredecessor(replay, interval);
        var result = new List<RangeRejectionFloor>(local.Length + incoming.Length);
        MergeOverlaps(local, incoming, start, end, continuing, interval.After != null, result);
        foreach (var prior in local)
        {
            if (prior.End > end)
                result.Add(prior.Start < end ? prior with { Start = checked((ulong)end) } : prior);
        }

        return [.. result];
    }

    private static void MergeOverlaps(
        RangeRejectionFloor[] local,
        RangeRejectionFloor[] incoming,
        ulong start,
        UInt128 end,
        bool continuing,
        bool hasCursor,
        List<RangeRejectionFloor> result)
    {
        var cursor = 0;
        foreach (var prior in local)
        {
            if (prior.Start >= end)
                break;
            if (prior.End <= start)
            {
                result.Add(prior);
                continue;
            }

            if (prior.Start < start)
                result.Add(prior with { End = start });

            if (continuing && prior.Start <= start && incoming[0].Issued != prior.Issued)
                incoming = MergeSharedFloor(incoming, in prior, start);

            cursor = ValidateFloors(incoming, in prior, cursor, !continuing && hasCursor && prior.Start <= start);
        }

        result.AddRange(incoming);
    }

    private static RangeRejectionFloor[] MergeSharedFloor(RangeRejectionFloor[] incoming, in RangeRejectionFloor prior, ulong start)
    {
        // Only this one overlapping hash has two local cutoffs. Preserve both neighbors.
        var next = (UInt128)start + 1;
        if (prior.End != next)
            throw new InvalidDataException("A previous publication extends beyond the transfer cursor.");
        var shared = incoming[0];
        if (shared.End > next)
        {
            var split = new RangeRejectionFloor[incoming.Length + 1];
            incoming.CopyTo(split, 1);
            split[1] = shared with { Start = checked((ulong)next) };
            incoming = split;
        }

        incoming[0] = shared with { End = next, Issued = Math.Max(shared.Issued, prior.Issued) };
        return incoming;
    }

    private static void RequireApplied(RangeGroupImage image, RangeTransferRecord record, RangeTransferStep step, RangeTransferReplay replay)
    {
        var interval = record.Identity;
        var configuration = step == RangeTransferStep.Activate ? interval.TargetConfiguration : interval.SourceConfiguration;
        if (record.Step != step || image.Cluster != interval.Cluster || image.Group != record.Group || image.Configuration != configuration || image.Applied != record.Position ||
            !replay.Matches(image) || replay.Latest(interval.Attempt) != record || !RangeRejectionFloor.IsOrdered(image.Floors))
            throw new InvalidDataException("Range effects do not match the applied participant prefix.");
    }

    private static bool SameOutcome(in GroupIdempotencyRecord left, in GroupIdempotencyRecord right) => left.Kind == right.Kind && left.CreatedUtc == right.CreatedUtc &&
                                                                                                        left.ResolvedUtc == right.ResolvedUtc &&
                                                                                                        left.OperationFingerprint.Span.SequenceEqual(
                                                                                                            right.OperationFingerprint.Span) &&
                                                                                                        left.RoutingKey.Span.SequenceEqual(right.RoutingKey.Span) &&
                                                                                                        left.OutcomePayload.Span.SequenceEqual(right.OutcomePayload.Span);

    private static int ValidateFloors(RangeRejectionFloor[] incoming, in RangeRejectionFloor prior, int cursor, bool matchFirst)
    {
        while (cursor < incoming.Length && incoming[cursor].End <= prior.Start)
            cursor++;
        for (var i = cursor; i < incoming.Length && incoming[i].Start < prior.End; i++)
        {
            if (incoming[i].Issued < prior.Issued || (matchFirst && i == 0 && incoming[i].Issued != prior.Issued))
                throw new InvalidDataException("Transfer would lower an existing rejection floor.");
        }

        return cursor;
    }
}
