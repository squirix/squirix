using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Runtime.InteropServices;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

/// <summary>Occupied units follow the replicated freeze, activation and refund, never a wall-clock timeout.</summary>
internal static class RangeOccupiedCharges
{
    internal static RangeGroupImage Credit(RangeGroupImage image, RangeTransferRecord record, RangeTransferPayloadResult payload)
    {
        if (image.Quota is not { Limit: > 0 })
            return image;

        RangeGrantState[] updated = [.. image.Grants];
        var remaining = new HashSet<string>(payload.Entries.Keys, StringComparer.Ordinal);
        foreach (var source in payload.SourceGrants)
        {
            var units = source.Units;
            if (!payload.Entries.TryGetValue(source.Cache, out var entries))
            {
                if (units != 0)
                    throw Invalid();
                continue;
            }

            if (units != entries.Count || !remaining.Remove(source.Cache))
                throw Invalid();

            CreditGrant(updated, source.Cache, CollectionsMarshal.AsSpan(entries), record, units);
        }

        return remaining.Count != 0 ? throw Invalid() : image with { Grants = updated };
    }

    internal static int Debit(RangeGrantState grant, RangeTransferRecord record)
    {
        foreach (var move in grant.Occupied)
        {
            if (move.Attempt != record.Identity.Attempt)
                continue;
            return move.Step != RangeTransferStep.Freeze || move.Position != record.Freeze ? throw Invalid() : move.Units;
        }

        return 0;
    }

    internal static RangeGroupImage Source(RangeGroupImage image, RangeTransferRecord record)
    {
        if (image.Quota is not { Limit: > 0 } || record.Freeze == default)
            return image;

        RangeGrantState[] updated = [.. image.Grants];
        for (var i = 0; i < updated.Length; i++)
        {
            var grant = updated[i];
            var (keys, count) = ApplyMembers(grant, record.Identity, record.Step == RangeTransferStep.Retire);
            if (record.Step != RangeTransferStep.Freeze && Debit(grant, record) != count)
                throw Invalid();
            if (count == 0)
                continue;

            updated[i] = record.Step == RangeTransferStep.Retire ? grant with { Keys = keys } : Adjust(grant, record, count);
        }

        return image with { Grants = updated };
    }

    private static RangeGrantState Adjust(RangeGrantState grant, RangeTransferRecord record, int units)
    {
        if (units <= 0 || record.Step is not (RangeTransferStep.Freeze or RangeTransferStep.Activate or RangeTransferStep.ReleaseFence))
            throw Invalid();

        foreach (var existing in grant.Occupied)
        {
            if (existing.Attempt == record.Identity.Attempt && (existing.Step != RangeTransferStep.Freeze || record.Step != RangeTransferStep.ReleaseFence))
                throw Invalid();
        }

        var delta = record.Step == RangeTransferStep.Freeze ? -units : units;
        var effective = checked(grant.Effective + delta);
        var charged = checked(grant.Charged + delta);
        if (effective > grant.Capacity || charged < 0 || charged > effective)
            throw Invalid();

        var movement = new RangeOccupiedMove(record.Identity.Attempt, record.Position, record.Step, units);
        return grant with { Effective = effective, Charged = charged, Occupied = [.. grant.Occupied, movement] };
    }

    private static void CreditGrant(RangeGrantState[] updated, string cache, ReadOnlySpan<string> entries, RangeTransferRecord record, int units)
    {
        for (var i = 0; i < updated.Length; i++)
        {
            var target = updated[i];
            if (!string.Equals(target.Cache, cache, StringComparison.Ordinal))
                continue;

            var keys = target.Keys;
            foreach (var key in entries)
            {
                if (keys.Contains(key) || !RangeServingPrefix.Inside(record.Identity, RangePartitioner.Hash(key), cache, key))
                    throw Invalid();
                keys = keys.Add(key);
            }

            updated[i] = Adjust(target, record, units) with { Keys = keys };
            return;
        }

        throw Invalid();
    }

    private static InvalidDataException Invalid() => new("Occupied transfer does not match the frozen namespace charges.");

    private static (ImmutableSortedSet<string> Keys, int Count) ApplyMembers(RangeGrantState grant, RangeTransferIdentity interval, bool retire)
    {
        // Seek to the batch frontier, then examine only intersecting hashes and collision peers.
        var lower = interval.After == null ? interval.Start : RangePartitioner.HashUtf8(Convert.FromHexString(interval.After.Key));
        var upper = interval.Through == null ? interval.End : (UInt128)RangePartitioner.HashUtf8(Convert.FromHexString(interval.Through.Key)) + 1;
        var keys = grant.Keys;
        int left = 0, right = keys.Count;
        while (left < right)
        {
            var middle = left + ((right - left) / 2);
            if (RangePartitioner.Hash(keys[middle]) < lower)
                left = middle + 1;
            else
                right = middle;
        }

        var remaining = keys;
        var count = 0;
        for (var i = left; i < keys.Count; i++)
        {
            var key = keys[i];
            var hash = RangePartitioner.Hash(key);
            if (hash >= upper)
                break;
            if (hash >= interval.Start && hash < interval.End && RangeServingPrefix.Inside(interval, hash, grant.Cache, key))
            {
                count++;
                if (retire)
                    remaining = remaining.Remove(key);
            }
        }

        return (remaining, count);
    }
}
