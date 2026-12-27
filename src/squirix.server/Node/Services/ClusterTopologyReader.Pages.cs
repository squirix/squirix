using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

internal static partial class ClusterTopologyReader
{
    internal static bool ExceedsLimit(CatalogCheckpoint? state, ClusterCollection collection)
    {
        if (state?.Membership == null)
            return false;

        var records = 1L + state.Membership.Admissions.Length + (state.Groups?.Placements.Length ?? 0) + (state.Ranges?.Routes.Length ?? 0);
        if (collection == ClusterCollection.Snapshot && state.Ranges?.Metadata is { } metadata)
        {
            records += metadata.Decisions.Length;
            records += metadata.Overlays.Length;
            records += metadata.Budget?.Hosts.Length ?? 0;
        }

        return records > ClusterCapabilities.ProjectionLimit;
    }

    internal static bool IsValidPage(ClusterPageQuery query, ClusterCollection collection, Guid clusterId)
    {
        if (query.Limit is < 1 or > ClusterCapabilities.PageLimit || !ClusterOperationReader.ValidFilters(query, collection))
            return false;

        if (query.OwnerGroupId is { } owner && (collection != ClusterCollection.Ranges || owner == Guid.Empty))
            return false;

        var cursor = query.Continuation;
        return cursor == null || (cursor.ClusterId == clusterId && cursor.Collection == collection && cursor.OwnerGroupId == query.OwnerGroupId &&
                                  cursor.OperationKind == query.OperationKind && cursor.OperationId == query.OperationId && cursor.TargetGroupId == query.TargetGroupId &&
                                  cursor.Confirmed == query.RequireCatalogQuorum && cursor.Position > 0 &&
                                  (query.ExpectedCatalogRevision == null || query.ExpectedCatalogRevision == cursor.Revision));
    }

    internal static Task<ClusterReadView> ReadPageAsync(
        CatalogHostState catalog,
        CatalogCheckpoint? state,
        ClusterCollection collection,
        ClusterPageQuery query,
        ReplicaGroupRegistry registry,
        TimeProvider clock,
        CancellationToken token)
    {
        if (!MatchesRevision(state, query))
            return Task.FromResult(new ClusterReadView(ClusterReadStatus.RevisionChanged, state));

        if (state?.Membership == null)
            return Task.FromResult(new ClusterReadView(ClusterReadStatus.CatalogNotReady));

        if (collection is ClusterCollection.Operations or ClusterCollection.Operation)
            return Task.FromResult(ClusterOperationReader.Read(state, query, token));

        if (collection == ClusterCollection.Nodes)
            return Task.FromResult(ReadMembers(state, query, token));

        if (collection == ClusterCollection.Ranges)
            return Task.FromResult(ReadIntervals(state, query, token));

        if (collection == ClusterCollection.Details)
            return Task.FromResult(new ClusterReadView(ClusterReadStatus.Success, state));

        var samples = new Samples(registry, clock, catalog.LocalNodeId, state);
        return collection == ClusterCollection.Group
            ? ReadSingleGroupAsync(state, query.GroupId, samples, catalog.Manifest, token)
            : ReadGroupsAsync(state, query, samples, catalog.Manifest, token);
    }

    internal static bool MatchesRevision(CatalogCheckpoint? state, ClusterPageQuery query)
    {
        var required = query.ExpectedCatalogRevision ?? query.Continuation?.Revision;
        return required == null || required == state?.Revision;
    }

    internal static ClusterReadView ReadIntervals(CatalogCheckpoint state, ClusterPageQuery query, CancellationToken token)
    {
        if (state.Ranges is not { Revision: > 0 } map)
            return new ClusterReadView(ClusterReadStatus.CatalogNotReady);

        var result = ImmutableArray.CreateBuilder<ClusterRange>(query.Limit);
        var index = query.Continuation?.Position ?? 0;
        for (; index < map.Routes.Length; index++)
        {
            token.ThrowIfCancellationRequested();
            var route = map.Routes[index];
            if (query.OwnerGroupId is { } owner && route.Owner != owner)
                continue;

            if (result.Count == query.Limit)
                break;

            result.Add(new ClusterRange(in route));
        }

        return new ClusterReadView(ClusterReadStatus.Success, state)
        {
            Ranges = result.ToImmutable(),
            Continuation = index < map.Routes.Length ? new ClusterContinuation(state.ClusterId, state.Revision, ClusterCollection.Ranges, query, index) : null,
        };
    }

    private static ClusterReadView ReadMembers(CatalogCheckpoint state, ClusterPageQuery query, CancellationToken token)
    {
        var members = state.Membership!;
        var result = ImmutableArray.CreateBuilder<ClusterMember>(query.Limit);
        var index = query.Continuation?.Position ?? 0;
        for (; index < members.Admissions.Length; index++)
        {
            token.ThrowIfCancellationRequested();
            var member = members.Admissions[index];
            if (members.IsRetired(member.Node.NodeId))
                continue;

            if (result.Count == query.Limit)
                break;

            result.Add(ReadMember(member, state.Ranges?.Metadata.Removal?.Request.NodeId));
        }

        return new ClusterReadView(ClusterReadStatus.Success, state)
        {
            Members = result.ToImmutable(),
            Continuation = index < members.Admissions.Length ? new ClusterContinuation(state.ClusterId, state.Revision, ClusterCollection.Nodes, query, index) : null,
        };
    }

    private static async Task<ClusterReadView> ReadSingleGroupAsync(
        CatalogCheckpoint state,
        Guid? groupId,
        Samples samples,
        GenesisManifest manifest,
        CancellationToken token)
    {
        var placement = groupId is { } id ? state.Groups?.FindPlacement(id) : null;
        if (groupId is { } requested && (placement == null || RangeGroupLifecycle.IsRetired(state, requested)))
            return new ClusterReadView(ClusterReadStatus.Success, state) { Groups = [] };

        var group = await samples.ReadGroupAsync(placement, manifest, token).ConfigureAwait(false);
        return new ClusterReadView(ClusterReadStatus.Success, state) { Groups = [group] };
    }

    private static async Task<ClusterReadView> ReadGroupsAsync(
        CatalogCheckpoint state,
        ClusterPageQuery query,
        Samples samples,
        GenesisManifest manifest,
        CancellationToken token)
    {
        var groups = state.Groups?.Placements ?? [];
        var result = ImmutableArray.CreateBuilder<ReplicaGroup>(query.Limit);
        var index = query.Continuation?.Position ?? 0;
        for (; index <= groups.Length; index++)
        {
            token.ThrowIfCancellationRequested();
            var group = index == 0 ? null : groups[index - 1];
            if (group != null && RangeGroupLifecycle.IsRetired(state, group.Plan.GroupId))
                continue;

            if (result.Count == query.Limit)
                break;

            result.Add(await samples.ReadGroupAsync(group, manifest, token).ConfigureAwait(false));
        }

        return new ClusterReadView(ClusterReadStatus.Success, state)
        {
            Groups = result.ToImmutable(),
            Continuation = index <= groups.Length ? new ClusterContinuation(state.ClusterId, state.Revision, ClusterCollection.Groups, query, index) : null,
        };
    }
}
