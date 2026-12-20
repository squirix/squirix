using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

internal static class RangeInitialPlacement
{
    internal static ImmutableArray<RangeRoute> Create(
        CatalogCheckpoint checkpoint, ulong revision, ImmutableArray<Guid> owners, ImmutableArray<Guid> rangeIds)
    {
        checkpoint.Validate();
        if (revision <= checkpoint.Revision || checkpoint.Slots != null || checkpoint.Ranges is { Revision: > 0 } ||
            owners.IsDefaultOrEmpty || owners.Length > 256 || rangeIds.IsDefault || owners.Length != rangeIds.Length)
            throw new InvalidDataException("Invalid initial range placement.");

        var groups = new HashSet<Guid>();
        var ids = checkpoint.Ranges == null ? new HashSet<Guid>() : new HashSet<Guid>(checkpoint.Ranges.Metadata.Retired);
        var routes = ImmutableArray.CreateBuilder<RangeRoute>(owners.Length);
        ulong start = 0;
        for (int i = 0; i < owners.Length; i++)
        {
            var owner = owners[i];
            RangeCatalogState.RequireReady(checkpoint, owner, revision);
            if (RangeGroupLifecycle.IsDraining(checkpoint, owner) || !groups.Add(owner) || rangeIds[i] == Guid.Empty || !ids.Add(rangeIds[i]))
                throw new InvalidDataException("Duplicate group or invalid initial range identifier.");

            UInt128 end = RangeBoundaryCodec.EndOfSpace * (uint)(i + 1) / (uint)owners.Length;
            routes.Add(new RangeRoute(rangeIds[i], start, end, owner, 1));
            if (i + 1 < owners.Length)
                start = checked((ulong)end);
        }

        return routes.MoveToImmutable();
    }
}
