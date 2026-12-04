using System;
using System.IO;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>The state of the catalog at one committed checkpoint, including pre-placement bootstrap.</summary>
/// <param name="ClusterId">The durable cluster identifier.</param>
/// <param name="Revision">The committed catalog log index.</param>
/// <param name="Slots">The serving slot map, once initial placement completes.</param>
/// <param name="Membership">The durable admitted node identities.</param>
[Immutable]
internal sealed record CatalogCheckpoint(Guid ClusterId, ulong Revision, CatalogSlotMap? Slots, CatalogMembership? Membership)
{
    internal CatalogCheckpoint(Guid clusterId, CatalogSlotMap slots)
        : this(clusterId, slots.Revision, slots, null)
    {
    }

    internal void Validate()
    {
        if (ClusterId == Guid.Empty || Revision == 0 || (Slots == null && Membership == null) || Slots?.Revision > Revision ||
            (Membership != null && (Membership.ClusterId != ClusterId || Membership.Revision > Revision)))
            throw new InvalidDataException("Catalog checkpoint contains incoherent committed state.");
    }

    internal void ValidateSuccessor(CatalogCheckpoint next)
    {
        if (next.ClusterId != ClusterId || next.Revision <= Revision)
            throw new InvalidDataException("Catalog checkpoint rolled back or changed clusters.");

        if (Membership != null)
        {
            if (next.Membership == null)
                throw new InvalidDataException("Catalog checkpoint lost the durable membership.");
            Membership.ValidateSuccessor(next.Membership);
        }

        if (Slots != null)
        {
            if (next.Slots == null)
                throw new InvalidDataException("Catalog checkpoint lost the serving slot map.");
            if (next.Slots.Revision != Slots.Revision)
                Slots.ValidateSuccessor(next.Slots);
            else if (!next.Slots.Ranges.AsSpan().SequenceEqual(Slots.Ranges.AsSpan()))
                throw new InvalidDataException("Catalog checkpoint changed ownership without a new routing revision.");
        }
    }
}
