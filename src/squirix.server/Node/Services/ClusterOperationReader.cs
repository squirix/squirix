using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Threading;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Traverses immutable evidence in catalog order. Only selected records are materialized.</summary>
internal static class ClusterOperationReader
{
    internal static bool ValidFilters(PageQuery query, ClusterCollection collection)
    {
        var kind = query.OperationKind;
        var empty = kind == null && query.OperationId == null && query.TargetGroupId == null;
        if (empty || collection != ClusterCollection.Operations)
            return empty;

        var validKind = kind == null || OperationKey.Code(kind) != 0;
        return validKind && (query.OperationId == null || (query.OperationId != Guid.Empty && kind != null)) &&
               (query.TargetGroupId == null || (query.TargetGroupId != Guid.Empty && (kind == null || kind == OperationKind.Expansion)));
    }

    internal static ClusterReadView Read(CatalogCheckpoint state, PageQuery query, CancellationToken token)
    {
        var items = ImmutableArray.CreateBuilder<Operation>();
        var position = 0;
        var start = query.Continuation?.Position ?? 0;
        ContinuationToken? next = null;
        foreach (var entry in Enumerate(state))
        {
            token.ThrowIfCancellationRequested();
            var index = position++;
            if (index < start || !Matches(in entry, query))
                continue;

            if (query.OperationKey != null)
                return new ClusterReadView(ReadStatus.Success, state) { Operation = Project(state, in entry, token) };

            if (items.Count == query.Limit)
            {
                next = new ContinuationToken(state.ClusterId, state.Revision, ClusterCollection.Operations, query, index);
                break;
            }

            items.Add(Project(state, in entry, token));
        }

        return query.OperationKey != null
            ? new ClusterReadView(ReadStatus.OperationUnknown, state)
            : new ClusterReadView(ReadStatus.Success, state) { Operations = items.ToImmutable(), Continuation = next };
    }

    private static IEnumerable<Entry> ManualOperations(RangeCatalogMetadata? metadata)
    {
        if (metadata is { Evaluations.IsDefault: false })
        {
            foreach (var evaluation in metadata.Evaluations)
                yield return new Entry(OperationKind.PlacementEvaluation, evaluation.OperationId, evaluation.Accepted, evaluation);
        }

        if (metadata is not { Transfers.IsDefault: false })
            yield break;
        foreach (var receipt in metadata.Transfers)
            yield return new Entry(OperationKind.LeadershipTransfer, receipt.Plan.Manual!.OperationId, receipt.Accepted, receipt);
    }

    private static IEnumerable<Entry> Enumerate(CatalogCheckpoint state)
    {
        var metadata = state.Ranges?.Metadata;
        foreach (var entry in ManualOperations(metadata))
            yield return entry;

        if (metadata?.Removal is { } removal)
            yield return new Entry(OperationKind.NodeRemoval, removal.Request.OperationId, removal.Revision, removal);
        if (metadata?.Expansion is { } expansion)
            yield return new Entry(OperationKind.Expansion, expansion.Plan, expansion.Accepted, expansion);
        if (metadata?.Placement.Pending is { } pending)
            yield return new Entry(OperationKind.Placement, pending.Id, metadata.Placement.AcceptedAt, pending);
        if (metadata?.Placement.Completed is { } completed)
            yield return new Entry(OperationKind.Placement, completed.Id, metadata.Placement.CompletedAcceptedAt, completed, metadata.Placement.CompletedAt);

        foreach (var group in state.Groups?.Placements ?? [])
        {
            yield return new Entry(OperationKind.GroupDeclaration, group.Plan.OperationId, group.DeclaringRevision, group);
            if (group.Learner is { } learner)
                yield return new Entry(OperationKind.ReplicaMove, learner.Plan.OperationId, learner.Revision, learner);
            foreach (var prior in group.PriorLearners)
                yield return new Entry(OperationKind.ReplicaMove, prior.Plan.OperationId, prior.Revision, prior);
        }

        foreach (var learner in state.MetadataLearners)
            yield return new Entry(OperationKind.MetadataReplacement, learner.Plan.OperationId, learner.Revision, learner);
        foreach (var item in state.Membership!.Retirements)
            yield return new Entry(OperationKind.NodeRemoval, item.Removal.Request.OperationId, item.Removal.Revision, item.Removal, item.Revision);
        foreach (var decision in metadata?.Decisions ?? [])
            yield return new Entry(OperationKind.RangeChange, decision.Change.Attempt, decision.Reservation, decision);
    }

    private static bool Matches(in Entry entry, PageQuery query)
    {
        if (query.OperationKey is { } key)
            return key.Kind == entry.Kind && key.Id == entry.Id && key.Accepted == entry.Accepted;

        var domain = query.OperationKind == null || query.OperationKind == entry.Kind;
        return domain && (query.OperationId == null || query.OperationId == entry.Id) &&
               (query.TargetGroupId == null || (entry.Record is RangeExpansion expansion && expansion.Target == query.TargetGroupId));
    }

    private static Operation Project(CatalogCheckpoint state, in Entry entry, CancellationToken token)
    {
        var key = new OperationKey(state.ClusterId, entry.Kind, entry.Id, entry.Accepted);
        return entry.Record switch
        {
            CatalogGroupPlacement group => OperationProjection.Declaration(state, in key, group),
            CatalogLearnerAssignment learner => OperationProjection.Assignment(state, in key, learner),
            PlacementEvaluation evaluation => RebalanceCommand.Project(state, evaluation),
            LeadershipReceipt receipt => TransferLeadershipCommand.Project(state, receipt),
            CatalogRemoval removal => OperationProjection.Removal(state, in key, removal, entry.Terminal, out _),
            RangeExpansion expansion => OperationProjection.Expansion(state, in key, expansion),
            RangePlacementIntent plan => OperationProjection.Placement(state, in key, plan, entry.Terminal),
            RangeDecision decision => OperationProjection.Change(state, in key, decision, token),
            _ => throw new InvalidOperationException("Unsupported catalog operation."),
        };
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Entry(OperationKind Kind, Guid Id, ulong Accepted, object Record, ulong? Terminal = null);
}
