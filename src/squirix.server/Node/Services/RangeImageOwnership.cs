using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Derives local ownership from the founding map and the published transfer history.</summary>
internal static class RangeImageOwnership
{
    internal static RangeGroupImage Add(RangeGroupImage image, in RangeRoute route)
    {
        if (route.Owner != image.Group)
            throw new InvalidDataException("Wrong target for a published range.");
        foreach (ref readonly var other in image.Owned.AsSpan())
        {
            if (other.Start < route.End && other.End > route.Start)
                throw new InvalidDataException("Overlapping local range ownership.");
        }

        RangeRoute[] owned = [.. image.Owned, route];
        Array.Sort(owned, static (a, b) => a.Start.CompareTo(b.Start));
        var floors = image.Floors;
        if (!RangeRejectionFloor.Covers(floors, route.Start, route.End))
        {
            if (route.Epoch != 1)
                throw new InvalidDataException("Transferred authority requires complete rejection floors.");
            floors = [.. floors, new RangeRejectionFloor(route.Start, route.End, -1)];
            Array.Sort(floors, static (a, b) => a.Start.CompareTo(b.Start));
        }

        return image with { Owned = owned, Floors = floors };
    }

    internal static RangeQuotaShare? QuotaFor(CatalogCheckpoint? catalog, Guid group) => catalog?.Ranges?.Metadata.NamespaceQuota is { } policy
        ? new RangeQuotaShare(policy.Limit, policy.Initial(catalog.ClusterId, group))
        : null;

    internal static RangeGroupImage Remove(RangeGroupImage image, in RangeRoute route)
    {
        var index = Array.IndexOf(image.Owned, route);
        if (index < 0)
            throw new InvalidDataException("Cannot retire a different range generation.");

        var owned = new RangeRoute[image.Owned.Length - 1];
        image.Owned.AsSpan(0, index).CopyTo(owned);
        image.Owned.AsSpan(index + 1).CopyTo(owned.AsSpan(index));
        return image with { Owned = owned };
    }

    internal static RangeGroupImage SplitFloors(RangeGroupImage image, ulong cut)
    {
        // Both children inherit the rejection threshold, never each other's retained outcomes.
        var floors = new List<RangeRejectionFloor>();
        foreach (var floor in image.Floors)
        {
            if (floor.Start < cut && cut < floor.End)
            {
                floors.Add(floor with { End = cut });
                floors.Add(floor with { Start = cut });
            }
            else
            {
                floors.Add(floor);
            }
        }

        return image with { Floors = [.. floors] };
    }

    internal static RangeGroupImage WithInitial(RangeGroupImage image, CatalogCheckpoint? catalog)
    {
        if (image.Quota == null && QuotaFor(catalog, image.Group) is { } quota)
        {
            quota.Validate(image.Grants);
            image = image with { Quota = quota };
        }

        return catalog?.Ranges switch
        {
            null => image,
            _ when image.Owned.Length != 0 || image.History.Length != 0 => image,
            { Revision: > 0 } => Initial(image, catalog),
            _ => WithFounder(image, catalog),
        };
    }

    private static RangeGroupImage Initial(RangeGroupImage image, CatalogCheckpoint catalog)
    {
        var ranges = catalog.Ranges!;
        var created = new HashSet<Guid>();
        var candidates = new Dictionary<Guid, RangeRoute>();
        foreach (var item in ranges.Metadata.Decisions)
        {
            if (item.Published == 0 || item.Change.Through != null)
                continue;
            foreach (var child in item.Change.Successors)
                _ = created.Add(child.Id);
            foreach (var parent in item.Change.Parents)
                candidates[parent.Id] = parent;
        }

        foreach (var route in ranges.Routes)
            candidates[route.Id] = route;
        foreach (var route in candidates.Values)
        {
            if (route.Owner == image.Group && !created.Contains(route.Id))
                image = Add(image, in route);
        }

        return image;
    }

    private static RangeGroupImage WithFounder(RangeGroupImage image, CatalogCheckpoint catalog) =>
        RangeInitialPlacement.Founder(catalog, image.Group) is { } route ? Add(image, in route) : image;
}
