using System;
using System.Text.Json.Serialization;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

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
/// <param name="Learner">The nonvoting learner assignment for an existing group.</param>
/// <param name="LearnerProof">The verified catch-up barrier of a pending learner.</param>
/// <param name="LearnerPromotion">The final committed configuration of the assigned learner.</param>
/// <param name="Range">The version 2 range transition and expected catalog revision.</param>
/// <param name="Intent">The version 2 placement queue transition.</param>
/// <param name="Removal">A revision-bound node removal request.</param>
/// <param name="Evaluation">The claim or decision for one manual planner pass.</param>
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
    CatalogLearnerPlan? Learner = null,
    CatalogLearnerProof? LearnerProof = null,
    CatalogLearnerPromotion? LearnerPromotion = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    RangeCatalogCommand? Range = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    RangePlacementIntentCommand? Intent = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    CatalogRemovalIntent? Removal = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    PlacementEvaluation? Evaluation = null)
{
    internal const int CurrentVersion = 1;
    internal const string GroupId = "cluster-catalog";
    internal const int RangeVersion = 2;

    internal bool HasShape() => HasMatchingPayload() && Operation switch
    {
        CatalogOperation.BeginRemoval or CatalogOperation.FinishRemoval => Version == RangeVersion && HasNoAdmission() && HasNoPlacement() && Removal?.IsValid(ClusterId) == true,
        CatalogOperation.EvaluatePlacement => ValidEvaluation(),
        CatalogOperation.Range => Version == RangeVersion && HasNoAdmission() && HasNoPlacement() && Range?.HasShape() == true,
        CatalogOperation.PlacementIntent or CatalogOperation.TransferLeadership => ValidIntent(),
        CatalogOperation.Genesis => this is { GenesisDigest.Length: 64, Join: null, AuthenticatedNode: null } && HasNoPlacement(),
        CatalogOperation.Admit => this is { GenesisDigest: null, Join: not null, AuthenticatedNode.Length: > 0 } && HasNoPlacement(),
        CatalogOperation.DeclareGroup => HasNoAdmission() && this is { Plan: not null, Proof: null, Learner: null, LearnerProof: null, LearnerPromotion: null },
        CatalogOperation.GroupReady => HasNoAdmission() && this is { Plan: null, Proof: not null, Learner: null, LearnerProof: null, LearnerPromotion: null },
        CatalogOperation.AssignLearner or CatalogOperation.AssignMetadataLearner => HasNoAdmission() && this is
        { Plan: null, Proof: null, Learner: not null, LearnerProof: null, LearnerPromotion: null },
        CatalogOperation.LearnerReady or CatalogOperation.MetadataLearnerReady => HasNoAdmission() && this is
        { Plan: null, Proof: null, Learner: null, LearnerProof: not null, LearnerPromotion: null },
        CatalogOperation.LearnerPromoted => HasNoAdmission() && this is { Plan: null, Proof: null, Learner: null, LearnerProof: null, LearnerPromotion: not null },
        _ => false,
    };

    private bool ValidEvaluation() => Version == RangeVersion && HasNoAdmission() && HasNoPlacement() && Evaluation?.ValidCommand() == true;

    private bool ValidIntent()
    {
        if (Version != RangeVersion || !HasNoAdmission() || !HasNoPlacement())
            return false;

        var command = Intent;
        if (command?.Intent is not { } plan || !command.HasShape())
            return false;

        if (Operation != plan.Operation)
            return false;

        // An evaluated plan is already queued. Only its follow-up steps belong here.
        var advancesPlan = plan.Manual == null && (command.Complete || command.AssignReplica);
        return plan.EvaluationId == Guid.Empty || advancesPlan;
    }

    private bool HasMatchingPayload() => (Operation == CatalogOperation.EvaluatePlacement || Evaluation == null) &&
                                         (Operation == CatalogOperation.Range || Range == null) &&
                                         (Operation is CatalogOperation.PlacementIntent or CatalogOperation.TransferLeadership || Intent == null) &&
                                         (Operation is CatalogOperation.BeginRemoval or CatalogOperation.FinishRemoval || Removal == null);

    private bool HasNoAdmission() => GenesisDigest == null && Join == null && AuthenticatedNode == null;

    private bool HasNoPlacement() => Plan == null && Proof == null && Learner == null && LearnerProof == null && LearnerPromotion == null;
}
