using System;
using System.Collections.Immutable;
using System.IO;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>The state of the catalog at one committed checkpoint, including pre-placement bootstrap.</summary>
/// <param name="ClusterId">The durable cluster identifier.</param>
/// <param name="Revision">The committed catalog log index.</param>
/// <param name="Membership">The durable admitted node identities.</param>
[Immutable]
internal sealed record CatalogCheckpoint(Guid ClusterId, ulong Revision, CatalogMembership? Membership)
{
    internal CatalogGroupDirectory? Groups { get; init; }

    internal ImmutableArray<CatalogLearnerAssignment> MetadataLearners { get; init; } = [];

    internal CatalogMetadataVoting? MetadataVoting { get; init; }

    internal RangeCatalogState? Ranges { get; init; }

    internal CatalogRemovalRequest.Refusal PreviewRemoval(CatalogRemovalRequest request, GenesisManifest manifest, out ImmutableArray<CatalogLearnerPlan> steps) =>
        request.Preview(this, manifest, out steps);

    internal void Validate()
    {
        if (ClusterId == Guid.Empty || Revision == 0 || (Membership != null && (Membership.ClusterId != ClusterId || Membership.Revision > Revision)))
            throw new InvalidDataException("Catalog checkpoint contains incoherent committed state.");

        if (Groups is { } groups)
        {
            if (Membership is not { } members)
                throw new InvalidDataException("Catalog group placements require durable membership.");

            groups.Validate(members, Revision);
        }

        MetadataVoting?.Validate(Membership, Revision);
        CatalogMetadataLearners.Validate(this);

        Ranges?.Validate(this);
        if (Membership != null)
        {
            foreach (var retirement in Membership.Retirements)
                retirement.Validate(this);
        }

        RangeDecisionLedger.Validate(this);
        RangeGroupLifecycle.Validate(this);
    }

    internal void ValidateSuccessor(CatalogCheckpoint next)
    {
        if (next.ClusterId != ClusterId || next.Revision <= Revision)
            throw new InvalidDataException("Catalog checkpoint rolled back or changed clusters.");

        if (Ranges == null != (next.Ranges == null))
            throw new InvalidDataException("A catalog cannot change format during recovery.");

        Ranges?.ValidateSuccessor(next.Ranges!, ClusterId, Revision);
        if (Ranges != null)
            RangeDecisionLedger.ValidateSuccessor(Ranges, next.Ranges!, Revision, ClusterId);
        RangeGroupLifecycle.ValidateSuccessor(this, next);
        ValidateMembershipSuccessor(next.Membership);
        CatalogRemoval.ValidateSuccessor(Ranges?.Metadata.Removal, next, Revision);

        CatalogMetadataVoting.ValidateSuccessor(MetadataVoting, next.MetadataVoting, Revision);
        CatalogMetadataLearners.ValidateSuccessor(this, next);

        if (Groups == null)
            next.Groups?.ValidateFirstAfter(Revision);
        else if (next.Groups is { } successor)
            Groups.ValidateSuccessor(successor, Revision);
        else
            throw new InvalidDataException("Catalog checkpoint lost committed group placements.");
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
