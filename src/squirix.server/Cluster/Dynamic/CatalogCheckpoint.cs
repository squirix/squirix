using System;
using System.Collections.Immutable;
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
    internal CatalogCheckpoint(Guid clusterId, ulong revision, CatalogMembership? membership)
        : this(clusterId, revision, null, membership)
    {
    }

    internal CatalogCheckpoint(Guid clusterId, CatalogSlotMap slots)
        : this(clusterId, slots.Revision, slots, null)
    {
    }

    internal RangeCatalogState? Ranges { get; init; }
    internal CatalogGroupDirectory? Groups { get; init; }
    internal CatalogMetadataVoting? MetadataVoting { get; init; }
    internal ImmutableArray<CatalogLearnerAssignment> MetadataLearners { get; init; } = [];

    internal ImmutableArray<CatalogTransferClaim> Transfers { get; init; } = [];

    internal void Validate()
    {
        if (ClusterId == Guid.Empty || Revision == 0 || Slots?.Revision > Revision ||
            (Membership != null && (Membership.ClusterId != ClusterId || Membership.Revision > Revision)))
            throw new InvalidDataException("Catalog checkpoint contains incoherent committed state.");

        if (Groups is { } groups)
        {
            if (Membership is not { } members)
                throw new InvalidDataException("Catalog group placements require durable membership.");

            groups.Validate(members, Revision);
        }

        MetadataVoting?.Validate(Membership, Revision);
        CatalogMetadataLearners.Validate(this);

        if (Slots != null)
            Groups?.ValidateSlots(Slots);

        Ranges?.Validate(this);
        RangeDecisionLedger.Validate(this);
        RangeGroupLifecycle.Validate(this);
        CatalogTransferLedger.Validate(this);
    }

    internal void ValidateSuccessor(CatalogCheckpoint next)
    {
        if (next.ClusterId != ClusterId || next.Revision <= Revision)
            throw new InvalidDataException("Catalog checkpoint rolled back or changed clusters.");

        if ((Ranges == null) != (next.Ranges == null))
            throw new InvalidDataException("A catalog cannot change format during recovery.");

        Ranges?.ValidateSuccessor(next.Ranges!, ClusterId, Revision);
        if (Ranges != null)
            RangeDecisionLedger.ValidateSuccessor(Ranges, next.Ranges!, Revision, ClusterId);
        RangeGroupLifecycle.ValidateSuccessor(this, next);
        ValidateMembershipSuccessor(next.Membership);

        CatalogMetadataVoting.ValidateSuccessor(MetadataVoting, next.MetadataVoting, Revision);
        CatalogMetadataLearners.ValidateSuccessor(this, next);

        if (Groups == null)
            next.Groups?.ValidateFirstAfter(Revision);
        else if (next.Groups is { } successor)
            Groups.ValidateSuccessor(successor, Revision);
        else
            throw new InvalidDataException("Catalog checkpoint lost committed group placements.");

        CatalogTransferLedger.ValidateSuccessor(this, next);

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

    private void ValidateMembershipSuccessor(CatalogMembership? membership)
    {
        if (Membership != null)
        {
            if (membership == null)
                throw new InvalidDataException("Catalog checkpoint lost the durable membership.");

            Membership.ValidateSuccessor(membership, Revision);
            return;
        }

        if (membership == null)
            return;

        foreach (var entry in membership.Admissions)
        {
            if (entry.Revision <= Revision)
                throw new InvalidDataException("Catalog checkpoint introduced membership at an earlier revision.");
        }
    }
}
