using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Runtime.InteropServices;
using System.Threading;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Traverses immutable evidence in catalog order. Only selected records are materialized.</summary>
internal static class ClusterOperationReader
{
    internal static bool ValidFilters(ClusterPageQuery query, ClusterCollection collection)
    {
        var kind = query.OperationKind;
        var empty = kind == null && query.OperationId == null && query.TargetGroupId == null;
        if (empty || collection != ClusterCollection.Operations)
            return empty;

        var validKind = kind == null || OperationKey.Code(kind) != 0;
        return validKind && (query.OperationId == null || (query.OperationId != Guid.Empty && kind != null)) &&
               (query.TargetGroupId == null || (query.TargetGroupId != Guid.Empty && (kind == null || kind == ClusterOperationKind.Expansion)));
    }

    internal static ClusterReadView Read(CatalogCheckpoint state, ClusterPageQuery query, CancellationToken token)
    {
        var items = ImmutableArray.CreateBuilder<ClusterOperation>();
        var position = 0;
        var start = query.Continuation?.Position ?? 0;
        ClusterContinuation? next = null;
        foreach (var entry in Enumerate(state))
        {
            token.ThrowIfCancellationRequested();
            var index = position++;
            if (index < start || !Matches(in entry, query))
                continue;

            if (query.OperationKey != null)
                return new ClusterReadView(ClusterReadStatus.Success, state) { Operation = Project(state, in entry, token) };

            if (items.Count == query.Limit)
            {
                next = new ClusterContinuation(state.ClusterId, state.Revision, ClusterCollection.Operations, query, index);
                break;
            }

            items.Add(Project(state, in entry, token));
        }

        return query.OperationKey != null
            ? new ClusterReadView(ClusterReadStatus.OperationUnknown, state)
            : new ClusterReadView(ClusterReadStatus.Success, state) { Operations = items.ToImmutable(), Continuation = next };
    }

    private static IEnumerable<Entry> ManualOperations(RangeCatalogMetadata? metadata)
    {
        if (metadata is { Evaluations.IsDefault: false })
        {
            foreach (var evaluation in metadata.Evaluations)
                yield return new Entry(ClusterOperationKind.PlacementEvaluation, evaluation.OperationId, evaluation.Accepted, evaluation);
        }

        if (metadata is { Transfers.IsDefault: false })
        {
            foreach (var receipt in metadata.Transfers)
                yield return new Entry(ClusterOperationKind.LeadershipTransfer, receipt.Plan.Manual!.OperationId, receipt.Accepted, receipt);
        }
    }

    private static IEnumerable<Entry> Enumerate(CatalogCheckpoint state)
    {
        var metadata = state.Ranges?.Metadata;
        foreach (var entry in ManualOperations(metadata))
            yield return entry;

        if (metadata?.Removal is { } removal)
            yield return new Entry(ClusterOperationKind.NodeRemoval, removal.Request.OperationId, removal.Revision, removal);
        if (metadata?.Expansion is { } expansion)
            yield return new Entry(ClusterOperationKind.Expansion, expansion.Plan, expansion.Accepted, expansion);
        if (metadata?.Placement.Pending is { } pending)
            yield return new Entry(ClusterOperationKind.Placement, pending.Id, metadata.Placement.AcceptedAt, pending);
        if (metadata?.Placement.Completed is { } completed)
            yield return new Entry(ClusterOperationKind.Placement, completed.Id, metadata.Placement.CompletedAcceptedAt, completed, metadata.Placement.CompletedAt);

        foreach (var group in state.Groups?.Placements ?? [])
        {
            yield return new Entry(ClusterOperationKind.GroupDeclaration, group.Plan.OperationId, group.DeclaringRevision, group);
            if (group.Learner is { } learner)
                yield return new Entry(ClusterOperationKind.ReplicaMove, learner.Plan.OperationId, learner.Revision, learner);
            foreach (var prior in group.PriorLearners)
                yield return new Entry(ClusterOperationKind.ReplicaMove, prior.Plan.OperationId, prior.Revision, prior);
        }

        foreach (var learner in state.MetadataLearners)
            yield return new Entry(ClusterOperationKind.MetadataReplacement, learner.Plan.OperationId, learner.Revision, learner);
        foreach (var item in state.Membership!.Retirements)
            yield return new Entry(ClusterOperationKind.NodeRemoval, item.Removal.Request.OperationId, item.Removal.Revision, item.Removal, item.Revision);
        foreach (var decision in metadata?.Decisions ?? [])
            yield return new Entry(ClusterOperationKind.RangeChange, decision.Change.Attempt, decision.Reservation, decision);
    }

    private static bool Matches(in Entry entry, ClusterPageQuery query)
    {
        if (query.OperationKey is { } key)
            return key.Kind == entry.Kind && key.Id == entry.Id && key.Accepted == entry.Accepted;

        var domain = query.OperationKind == null || query.OperationKind == entry.Kind;
        return domain && (query.OperationId == null || query.OperationId == entry.Id) &&
               (query.TargetGroupId == null || (entry.Record is RangeExpansion expansion && expansion.Target == query.TargetGroupId));
    }

    private static ClusterOperation Project(CatalogCheckpoint state, in Entry entry, CancellationToken token)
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
    private readonly record struct Entry(ClusterOperationKind Kind, Guid Id, ulong Accepted, object Record, ulong? Terminal = null);
}
