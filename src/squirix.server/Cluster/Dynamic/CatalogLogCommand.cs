using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A versioned metadata log operation bound to its cluster and log position.</summary>
/// <param name="Version">The metadata command schema version.</param>
/// <param name="ClusterId">The cluster whose metadata group owns the command.</param>
/// <param name="Index">The exact log index.</param>
/// <param name="Term">The log term.</param>
/// <param name="Operation">The kind of committed catalog operation.</param>
/// <param name="GenesisDigest">The common digest supplied by an explicit genesis.</param>
/// <param name="Join">The authenticated join request, for an admission.</param>
/// <param name="AuthenticatedNode">The peer identity established during the request.</param>
/// <param name="Plan">The authorized catalog group plan.</param>
/// <param name="Proof">Readiness evidence for the group.</param>
/// <param name="InitialOwners">Groups requested for the initial serving map.</param>
/// <param name="Learner">The nonvoting learner assignment for an existing group.</param>
/// <param name="LearnerProof">The verified catch-up barrier of a pending learner.</param>
/// <param name="LearnerPromotion">The final committed configuration of the assigned learner.</param>
/// <param name="Transfer">The conditional transition for a slot transfer.</param>
/// <param name="Range">The version 2 range transition and expected catalog revision.</param>
/// <param name="Intent">The version 2 placement queue transition.</param>
[Immutable]
internal sealed record CatalogLogCommand(
    int Version,
    Guid ClusterId,
    ulong Index,
    ulong Term,
    CatalogOperation Operation,
    string? GenesisDigest,
    CatalogJoinRequest? Join,
    string? AuthenticatedNode,
    CatalogGroupPlan? Plan = null,
    CatalogGroupProof? Proof = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] ImmutableArray<Guid> InitialOwners = default,
    CatalogLearnerPlan? Learner = null,
    CatalogLearnerProof? LearnerProof = null,
    CatalogLearnerPromotion? LearnerPromotion = null,
    CatalogTransferCommand? Transfer = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] RangeCatalogCommand? Range = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)] RangePlacementIntentCommand? Intent = null)
{
    internal const int CurrentVersion = 1;
    internal const int RangeVersion = 2;
    internal const string GroupId = "cluster-catalog";

    internal bool HasShape() => (Operation == CatalogOperation.Range || Range == null) &&
        (Operation == CatalogOperation.PlacementIntent || Intent == null) &&
        (Version != RangeVersion || Operation is not (CatalogOperation.PublishSlots or CatalogOperation.Transfer)) &&
        (Operation == CatalogOperation.Transfer || Transfer == null) && Operation switch
    {
        CatalogOperation.Range => Version == RangeVersion && HasNoAdmission() && HasNoPlacement() && Range?.HasShape() == true,
        CatalogOperation.PlacementIntent => Version == RangeVersion && HasNoAdmission() && HasNoPlacement() && Intent?.HasShape() == true,
        CatalogOperation.Genesis => this is { GenesisDigest.Length: 64, Join: null, AuthenticatedNode: null } && HasNoPlacement(),
        CatalogOperation.Admit => this is { GenesisDigest: null, Join: not null, AuthenticatedNode.Length: > 0 } && HasNoPlacement(),
        CatalogOperation.DeclareGroup => HasNoAdmission() && this is { Plan: not null, Proof: null, InitialOwners.IsDefault: true, Learner: null, LearnerProof: null, LearnerPromotion: null },
        CatalogOperation.GroupReady => HasNoAdmission() && this is { Plan: null, Proof: not null, InitialOwners.IsDefault: true, Learner: null, LearnerProof: null, LearnerPromotion: null },
        CatalogOperation.PublishSlots => HasNoAdmission() && Plan == null && Proof == null && Learner == null && LearnerProof == null && LearnerPromotion == null && !InitialOwners.IsDefaultOrEmpty,
        CatalogOperation.AssignLearner or CatalogOperation.AssignMetadataLearner => HasNoAdmission() && this is { Plan: null, Proof: null, InitialOwners.IsDefault: true, Learner: not null, LearnerProof: null, LearnerPromotion: null },
        CatalogOperation.LearnerReady or CatalogOperation.MetadataLearnerReady => HasNoAdmission() && this is { Plan: null, Proof: null, InitialOwners.IsDefault: true, Learner: null, LearnerProof: not null, LearnerPromotion: null },
        CatalogOperation.LearnerPromoted => HasNoAdmission() && this is { Plan: null, Proof: null, InitialOwners.IsDefault: true, Learner: null, LearnerProof: null, LearnerPromotion: not null },
        CatalogOperation.Transfer => HasNoAdmission() && HasNoPlacement() && Transfer?.HasShape() == true,
        _ => false,
    };

    private bool HasNoAdmission() => GenesisDigest == null && Join == null && AuthenticatedNode == null;

    private bool HasNoPlacement() => Plan == null && Proof == null && InitialOwners.IsDefault && Learner == null && LearnerProof == null && LearnerPromotion == null;
}
