using System.IO;

namespace Squirix.Server.Storage.Replication;

/// <summary>Frozen namespace default for this group. A missing policy never implies unlimited authority.</summary>
/// <param name="Limit">The namespace capacity limit.</param>
/// <param name="Initial">The initial allocation for this group.</param>
[System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Auto)]
internal readonly record struct RangeQuotaShare(int Limit, int Initial)
{
    internal void Validate(RangeGrantState[] grants)
    {
        if (Limit < 0 || Initial < 0 || Initial > Limit)
            throw new InvalidDataException("Invalid bootstrap namespace share.");

        foreach (var grant in grants)
        {
            if (grant.Capacity != Limit || grant.Initial != Initial || grant.Configuration != 1 || grant.Keys.Count < grant.Charged)
                throw new InvalidDataException("Grant differs from the durable namespace policy.");

            // Occupied units must be bound to the handoff WAL through Occupied, never a second credit in History.
            foreach (var move in grant.History)
            {
                if (move.Key != null)
                    throw new InvalidDataException("An occupied grant requires a committed handoff.");
            }
        }
    }

    internal RangeGroupImage Materialize(RangeGroupImage image, string cache)
    {
        if (image.Quota != this || string.IsNullOrWhiteSpace(cache))
            throw new InvalidDataException("The namespace does not have a durable quota policy.");
        foreach (var current in image.Grants)
        {
            if (string.Equals(current.Cache, cache, System.StringComparison.Ordinal))
                return image;
        }

        var grant = new RangeGrantState(cache, 1, Limit, Initial, Initial, 0, []);
        return image with { Grants = [.. image.Grants, grant] };
    }
}
