using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.ClusterRuntime.Dynamic;

internal sealed record RangeCatalogCommand(
    RangeCatalogAction Action,
    ulong ExpectedRevision,
    RangeChange? Change = null,
    HandoffLogPosition? Barrier = null,
    HandoffLogPosition? Ready = null,
    string? Digest = null,
    ulong Decision = 0,
    HandoffLogPosition? Applied = null,
    HandoffLogPosition? Cleanup = null,
    Guid Group = default,
    RangeGroupLifecycleProof? Retirement = null,
    RangeCatalogPolicy? Policy = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    ImmutableArray<Guid> Owners = default,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    ImmutableArray<Guid> Ids = default,
    RangePlacementBudgetHost? Host = null,
    RangeGrantIntent? Grant = null,
    RangeGrantResult? Result = null,
    CatalogLearnerPlan? Learner = null)
{
    internal bool HasShape()
    {
        if (ExpectedRevision == 0)
            return false;

        var empty = new RangeCatalogCommand(Action, ExpectedRevision);
        return Action switch
        {
            RangeCatalogAction.Grant => Grant?.IsValid() == true && (Result == null || (Result.Value.Attempt == Grant.Attempt && Result.Value.Position.IsValid())) &&
                                        this == empty with { Grant = Grant, Result = Result },
            RangeCatalogAction.Initial => !Owners.IsDefaultOrEmpty && !Ids.IsDefaultOrEmpty && Ids.Length == Owners.Length && this == empty with { Owners = Owners, Ids = Ids },
            RangeCatalogAction.AssignReplica => Learner is { } plan && plan.OperationId != Guid.Empty && plan.GroupId != Guid.Empty &&
                                                !string.IsNullOrWhiteSpace(plan.CandidateNodeId) && !string.IsNullOrWhiteSpace(plan.ReplacedNodeId) &&
                                                !string.Equals(plan.CandidateNodeId, plan.ReplacedNodeId, StringComparison.Ordinal) && this == empty with { Learner = plan },
            RangeCatalogAction.EnrollHost or RangeCatalogAction.UpdateBudget => Host is { EnrolledAt: 0, UpdatedAt: 0 } && this == empty with { Host = Host },
            RangeCatalogAction.Policy => Policy != null && this == empty with { Policy = Policy },
            RangeCatalogAction.Expand or RangeCatalogAction.Drain => Group != Guid.Empty && this == empty with { Group = Group },
            RangeCatalogAction.Retire => Retirement != null && this == empty with { Retirement = Retirement },
            _ => Change is { Parents.IsDefaultOrEmpty: false, Successors.IsDefaultOrEmpty: false } && IsTransition(empty with { Change = Change }),
        };
    }

    private bool IsTransition(RangeCatalogCommand basis) => Action switch
    {
        RangeCatalogAction.Reserve or RangeCatalogAction.Abort => this == basis,
        RangeCatalogAction.Commit => Barrier is { } barrier && barrier.IsValid() && Ready != null == Change!.IsTransfer && Ready?.IsValid() != false && Digest is { Length: 64 } &&
                                     HandoffBoundary.IsHex(Digest) && this == basis with { Barrier = Barrier, Ready = Ready, Digest = Digest },
        RangeCatalogAction.Publish => Decision != 0 && Applied is { } applied && applied.IsValid() && this == basis with { Decision = Decision, Applied = Applied },
        RangeCatalogAction.Release => Decision != 0 && Cleanup is { } cleanup && cleanup.IsValid() && this == basis with { Decision = Decision, Cleanup = Cleanup },
        _ => false,
    };
}
