using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

internal enum RangeCatalogAction
{
    Initial = 1,
    Reserve,
    Commit,
    Abort,
    Publish,
    Release,
    Drain,
    Retire,
    Policy,
    EnrollHost,
    Grant,
    Expand,
    AssignReplica,
}

internal sealed record RangeChange(
    Guid Plan, Guid Attempt, ulong SourceConfiguration, ulong TargetConfiguration,
    ImmutableArray<RangeRoute> Parents, ImmutableArray<RangeRoute> Successors)
{
    internal bool IsTransfer => Parents.Length == 1 && Successors.Length == 1;

    public HandoffBoundary? After { get; init; }

    public HandoffBoundary? Through { get; init; }

    internal bool SameAs(RangeChange other) =>
        Plan == other.Plan && Attempt == other.Attempt && After == other.After && Through == other.Through &&
        SourceConfiguration == other.SourceConfiguration &&
        TargetConfiguration == other.TargetConfiguration && Parents.AsSpan().SequenceEqual(other.Parents.AsSpan()) &&
        Successors.AsSpan().SequenceEqual(other.Successors.AsSpan());
}

internal sealed record RangeDecision(
    RangeChange Change, ulong Reservation, HandoffLogPosition? Barrier = null, HandoffLogPosition? Ready = null,
    string? Digest = null, ulong Decision = 0, bool Aborted = false, HandoffLogPosition? Applied = null,
    ulong Published = 0, HandoffLogPosition? Cleanup = null, ulong Released = 0,
    ulong DecisionTerm = 0, ulong PublicationTerm = 0);

internal sealed record RangeCatalogCommand(
    RangeCatalogAction Action, ulong ExpectedRevision, RangeChange? Change = null,
    HandoffLogPosition? Barrier = null, HandoffLogPosition? Ready = null, string? Digest = null,
    ulong Decision = 0, HandoffLogPosition? Applied = null, HandoffLogPosition? Cleanup = null,
    Guid Group = default, RangeGroupLifecycleProof? Retirement = null, RangeCatalogPolicy? Policy = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] ImmutableArray<Guid> Owners = default,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)] ImmutableArray<Guid> Ids = default,
    RangePlacementBudgetHost? Host = null, RangeGrantIntent? Grant = null, RangeGrantResult? Result = null,
    CatalogLearnerPlan? Learner = null)
{
    internal bool HasShape()
    {
        if (ExpectedRevision == 0)
            return false;

        var empty = new RangeCatalogCommand(Action, ExpectedRevision);
        return Action switch
        {
            RangeCatalogAction.Grant => Grant != null && RangeGrantLedger.Valid(Grant) &&
                (Result == null || (Result.Value.Attempt == Grant.Attempt && Result.Value.Position.IsValid())) &&
                this == (empty with { Grant = Grant, Result = Result }),
            RangeCatalogAction.Initial => !Owners.IsDefaultOrEmpty && !Ids.IsDefaultOrEmpty && Ids.Length == Owners.Length &&
                this == (empty with { Owners = Owners, Ids = Ids }),
            RangeCatalogAction.AssignReplica => Learner is { } plan && plan.OperationId != Guid.Empty && plan.GroupId != Guid.Empty &&
                !string.IsNullOrWhiteSpace(plan.CandidateNodeId) && !string.IsNullOrWhiteSpace(plan.ReplacedNodeId) &&
                plan.CandidateNodeId != plan.ReplacedNodeId && this == (empty with { Learner = plan }),
            RangeCatalogAction.EnrollHost => Host is { EnrolledAt: 0 } && this == (empty with { Host = Host }),
            RangeCatalogAction.Policy => Policy != null && this == (empty with { Policy = Policy }),
            RangeCatalogAction.Expand or RangeCatalogAction.Drain => Group != Guid.Empty && this == (empty with { Group = Group }),
            RangeCatalogAction.Retire => Retirement != null && this == (empty with { Retirement = Retirement }),
            _ => Change is { Parents.IsDefaultOrEmpty: false, Successors.IsDefaultOrEmpty: false } && IsTransition(empty with { Change = Change }),
        };
    }

    private bool IsTransition(RangeCatalogCommand basis) => Action switch
    {
        RangeCatalogAction.Reserve or RangeCatalogAction.Abort => this == basis,
        RangeCatalogAction.Commit => Barrier is { } barrier && barrier.IsValid() && Ready.HasValue == Change!.IsTransfer &&
            (Ready == null || Ready.Value.IsValid()) && Digest is { Length: 64 } && HandoffBoundary.IsHex(Digest) &&
            this == (basis with { Barrier = Barrier, Ready = Ready, Digest = Digest }),
        RangeCatalogAction.Publish => Decision != 0 && Applied is { } applied && applied.IsValid() &&
            this == (basis with { Decision = Decision, Applied = Applied }),
        RangeCatalogAction.Release => Decision != 0 && Cleanup is { } cleanup && cleanup.IsValid() &&
            this == (basis with { Decision = Decision, Cleanup = Cleanup }),
        _ => false,
    };
}
