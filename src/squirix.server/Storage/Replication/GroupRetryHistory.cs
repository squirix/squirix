using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Storage.Replication;

/// <summary>Exact rejection history for keyed log records outside a range image.</summary>
/// <remarks>
/// Without an ownership map the only proven interval is the single routed hash.
/// Range participants instead collect their receipts and original interval boundaries in RangeGroupImage.
/// </remarks>
[Mutable]
internal sealed class GroupRetryHistory
{
    private readonly Lock _gate = new();
    private readonly SortedDictionary<ulong, long> _points = [];

    internal static bool IsValid(ReadOnlySpan<byte> image) => TryRead(image, out _);

    internal void Advance(ulong hash, long issued)
    {
        if (issued is < 0 or > RangeRejectionFloor.MaximumIssued)
            throw new InvalidDataException("Invalid retry boundary.");

        lock (_gate)
        {
            if (issued > _points.GetValueOrDefault(hash, -1L))
                _points[hash] = issued;
        }
    }

    internal byte[] Capture()
    {
        lock (_gate)
        {
            if (_points.Count == 0)
                return [];

            var floors = new RangeRejectionFloor[_points.Count];
            var index = 0;
            foreach (var (hash, issued) in _points)
                floors[index++] = new RangeRejectionFloor(hash, (UInt128)hash + 1, issued);

            return RangeRetryCheckpoint.Pack(floors, []);
        }
    }

    internal void Merge(ReadOnlySpan<byte> image)
    {
        if (image.IsEmpty)
            return;

        if (!TryRead(image, out var floors))
            throw new InvalidDataException("Invalid group retry checkpoint.");

        lock (_gate)
        {
            foreach (var floor in floors)
            {
                if (floor.Issued > _points.GetValueOrDefault(floor.Start, -1L))
                    _points[floor.Start] = floor.Issued;
            }
        }
    }

    internal void Observe(in GroupIdempotencyRecord record)
    {
        if (record is { IsResolved: true, RoutingKey.IsEmpty: false })
            Observe(record.OperationId, record.RoutingKey.Span);
    }

    internal void Observe(string id, ReadOnlySpan<byte> key)
    {
        var issued = RangeRejectionFloor.IssuedAt(id);
        if (issued >= 0)
            Advance(RangePartitioner.HashUtf8(key), issued);
    }

    internal long Read(ulong hash)
    {
        lock (_gate)
            return _points.GetValueOrDefault(hash, -1L);
    }

    private static bool TryRead(ReadOnlySpan<byte> image, out RangeRejectionFloor[] floors)
    {
        if (!RangeRetryCheckpoint.TryUnpack(image, out floors, out var receipts) || receipts.Length != 0 || floors.Length == 0)
            return false;

        foreach (var floor in floors)
        {
            if (floor.End != (UInt128)floor.Start + 1 || floor.Issued < 0)
                return false;
        }

        return true;
    }
}
