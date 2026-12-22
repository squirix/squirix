using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using Squirix.Transport.Wire;

namespace Squirix.Server.Storage.Replication;

/// <summary>A contiguous rejection interval. Minus one is explicit coverage with no collected IDs.</summary>
internal readonly record struct RangeRejectionFloor(ulong Start, UInt128 End, long Issued)
{
    internal const long MaximumIssued = 0xffffffffffff;

    internal static long IssuedAt(string id) =>
        id.Length == 32 && id[12] == '7' && id[16] is '8' or '9' or 'a' or 'b' &&
        long.TryParse(id.AsSpan(0, 12), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out var value)
            ? value
            : -1;

    internal static bool IsOrdered(ReadOnlySpan<RangeRejectionFloor> floors)
    {
        UInt128 cursor = 0;
        foreach (var floor in floors)
        {
            if (floor.Start < cursor || floor.End <= floor.Start || floor.End > RangeBoundaryCodec.EndOfSpace ||
                floor.Issued is < -1 or > RangeRejectionFloor.MaximumIssued)
                return false;

            cursor = floor.End;
        }

        return true;
    }

    internal static bool Covers(ReadOnlySpan<RangeRejectionFloor> floors, ulong start, UInt128 end)
    {
        if (start >= end || end > RangeBoundaryCodec.EndOfSpace || !IsOrdered(floors))
            return false;

        UInt128 cursor = start;
        foreach (var floor in floors)
        {
            if (floor.Start > cursor)
                return false;

            if (floor.End > cursor)
                cursor = floor.End;

            if (cursor >= end)
                return true;
        }

        return false;
    }

    // Merging concatenates the sorted slices. Never collapse neighboring histories to a single timestamp.
    internal static RangeRejectionFloor[] Slice(ReadOnlySpan<RangeRejectionFloor> floors, ulong start, UInt128 end)
    {
        if (!Covers(floors, start, end))
            throw new InvalidDataException("Incomplete retry coverage.");

        var result = new List<RangeRejectionFloor>();
        foreach (var floor in floors)
        {
            if (floor.Start >= end)
                break;

            if (floor.End > start)
                result.Add(new RangeRejectionFloor(Math.Max(floor.Start, start), UInt128.Min(floor.End, end), floor.Issued));
        }

        return [.. result];
    }

    // Call only on a validated ordered checkpoint. Missing coverage cannot authorize a fresh effect.
    internal static bool Allows(ReadOnlySpan<RangeRejectionFloor> floors, ulong hash, string operationId)
    {
        var issued = RangeRejectionFloor.IssuedAt(operationId);
        int low = 0;
        int high = floors.Length;
        while (low < high)
        {
            int middle = low + ((high - low) / 2);
            var floor = floors[middle];
            if (hash < floor.Start)
                high = middle;
            else if (hash >= floor.End)
                low = middle + 1;
            else
                return issued > floor.Issued;
        }

        return false;
    }
}
