using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

internal static class RangeInitialPlacement
{
    // The voting record and leader barrier precede map publication. Seed the physical
    // image from the same immutable assignment without opening the serving gate.
    internal static RangeRoute? Founder(CatalogCheckpoint checkpoint, Guid group)
    {
        if (checkpoint.Ranges is not { Revision: 0, Metadata.NamespaceQuota: { } quota } ||
            checkpoint.Groups?.FindPlacement(group) == null)
            return null;

        for (int i = 0; i < quota.InitialGroups; i++)
        {
            if (RangeGroupAllocation.InitialGroupId(checkpoint.ClusterId, i) == group)
                return Route(RangeGroupAllocation.InitialRangeId(checkpoint.ClusterId, i), group, i, quota.InitialGroups);
        }

        return null;
    }

    internal static RangeRoute Route(Guid id, Guid owner, int ordinal, int count) =>
        new(id, checked((ulong)(RangeBoundaryCodec.EndOfSpace * (uint)ordinal / (uint)count)),
            RangeBoundaryCodec.EndOfSpace * (uint)(ordinal + 1) / (uint)count, owner, 1);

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
        for (int i = 0; i < owners.Length; i++)
        {
            var owner = owners[i];
            RangeCatalogState.RequireReady(checkpoint, owner, revision);
            if (RangeGroupLifecycle.IsDraining(checkpoint, owner) || !groups.Add(owner) || rangeIds[i] == Guid.Empty || !ids.Add(rangeIds[i]))
                throw new InvalidDataException("Duplicate group or invalid initial range identifier.");

            routes.Add(Route(rangeIds[i], owner, i, owners.Length));
        }

        return routes.MoveToImmutable();
    }
}
