using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using Squirix.Transport.Wire;

namespace Squirix.Server.ClusterRuntime.Dynamic;

internal sealed record RangeCatalogState(ulong Revision, ImmutableArray<RangeRoute> Routes, RangeCatalogMetadata Metadata)
{
    internal static void RequireReady(CatalogCheckpoint checkpoint, Guid group, ulong at)
    {
        if (group == Guid.Empty || group == Guid.AllBitsSet || checkpoint.Groups?.FindPlacement(group) is not { Proof: not null } placement || placement.ReadyRevision >= at)
            throw new InvalidDataException("Range metadata refers to an unready group.");
    }

    internal void Validate(CatalogCheckpoint checkpoint)
    {
        if ((checkpoint.Membership == null && (!Routes.IsEmpty || checkpoint.Groups != null || !Metadata.Capacity.IsEmpty || !Metadata.Overlays.IsEmpty ||
                                               !Metadata.Decisions.IsEmpty || !Metadata.Retired.IsEmpty || !Metadata.Lifecycle.IsEmpty)) || Revision > checkpoint.Revision ||
            Routes.IsDefault || Routes.IsEmpty != (Revision == 0) || (!Routes.IsEmpty && !RangeRouteMap.TryCreate(checkpoint.ClusterId, Revision, Routes.AsSpan(), out _)))
            throw new InvalidDataException("Invalid range catalog geometry.");

        if (Metadata.Budget is { } budget && !budget.FitsExisting(checkpoint))
            throw new InvalidDataException("Range placements exceed the committed admission budget.");

        var active = new Dictionary<Guid, RangeRoute>();
        if (checkpoint.Groups is { } groups)
        {
            var count = 0;
            foreach (var placement in groups.Placements)
            {
                if (!RangeGroupLifecycle.IsRetired(checkpoint, placement.Plan.GroupId) && ++count > (Metadata.Budget?.GroupLimit ?? 256))
                    throw new InvalidDataException("Catalog exceeds the active data group limit.");
            }
        }

        foreach (var route in Routes)
        {
            RequireReady(checkpoint, route.Owner, Revision);
            active.Add(route.Id, route);
        }

        Metadata.Validate(checkpoint, active);
    }

    internal void ValidateSuccessor(RangeCatalogState next, Guid cluster, ulong previous)
    {
        if (Metadata.NamespaceQuota != next.Metadata.NamespaceQuota)
            throw new InvalidDataException("A catalog successor cannot reassign bootstrap capacity.");

        if (Metadata.Budget == null != (next.Metadata.Budget == null) || (Metadata.Budget != null && !next.Metadata.Budget!.Extends(Metadata.Budget, previous)))
            throw new InvalidDataException("The cluster placement budget changed without authorization.");

        var retired = new HashSet<Guid>(next.Metadata.Retired);
        if (!RetainsAll(retired) || next.Metadata.Policy.Revision < Metadata.Policy.Revision ||
            (next.Metadata.Policy.Revision <= previous && next.Metadata.Policy != Metadata.Policy))
            throw new InvalidDataException("Range checkpoint lost retirement or policy evidence.");

        ValidateGeometry(next, cluster, previous, retired);

        RangeCatalogBalances.ValidateSuccessor(Metadata.Capacity, next.Metadata.Capacity, previous);
        RangeExpansion.ValidateSuccessor(Metadata.Expansion, next.Metadata.Expansion, previous);
        Metadata.Placement.ValidateSuccessor(next.Metadata.Placement, previous);
        PlacementEvaluation.ValidateSuccessor(Metadata.Evaluations, next.Metadata.Evaluations, previous);
        LeadershipReceipt.ValidateSuccessor(Metadata.Transfers, next.Metadata.Transfers, previous);
        ValidatePrefixes(next, previous, retired);
    }

    private bool RetainsAll(HashSet<Guid> retired)
    {
        foreach (var id in Metadata.Retired)
        {
            if (!retired.Contains(id))
                return false;
        }

        return true;
    }

    private void ValidateGeometry(RangeCatalogState next, Guid cluster, ulong previous, HashSet<Guid> retired)
    {
        if (Revision == next.Revision)
        {
            if (!Routes.AsSpan().SequenceEqual(next.Routes.AsSpan()))
                throw new InvalidDataException("Range map changed without advancing its revision.");

            return;
        }

        if (next.Revision <= previous)
            throw new InvalidDataException("Range map revision regressed.");

        var retained = new HashSet<Guid>();
        foreach (var route in next.Routes)
            retained.Add(route.Id);

        foreach (var parent in Routes)
        {
            if (!retained.Contains(parent.Id) && !retired.Contains(parent.Id))
                throw new InvalidDataException("A range identity disappeared without retirement.");
        }

        if (Revision != 0 && (!RangeRouteMap.TryCreate(cluster, Revision, Routes.AsSpan(), out var map) || !RangeRouteMap.TryRefresh(
                ref map,
                cluster,
                next.Revision,
                next.Routes.AsSpan(),
                next.Metadata.Retired.AsSpan())))
            throw new InvalidDataException("Range checkpoint contains stale geometry.");
    }

    private void ValidatePrefixes(RangeCatalogState next, ulong previous, HashSet<Guid> retired)
    {
        foreach (var overlay in Metadata.Overlays)
        {
            if (!retired.Contains(overlay.Parent))
            {
                if (!next.Metadata.Overlays.AsSpan().Contains(overlay))
                    throw new InvalidDataException("An activated prefix lost its ownership proof.");

                continue;
            }

            // ValidatePublications replays subsequent moves from the closing successor.
            var closed = false;
            foreach (var item in next.Metadata.Decisions)
            {
                var change = item.Change;
                if (change.IsTransfer && change.Parents[0].Id == overlay.Parent && change.Plan == overlay.Plan && change.Successors[0].Owner == overlay.Target &&
                    change.Through == null && change.After != null && item.Published > previous)
                {
                    closed = true;
                    break;
                }
            }

            if (!closed)
                throw new InvalidDataException("A retired range lost its activated prefix.");
        }
    }
}
