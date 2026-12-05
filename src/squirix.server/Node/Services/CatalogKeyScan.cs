using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.LocalCache;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;
using Squirix.Transport.Binary;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Node.Services;

/// <summary>Fences scan pages by the committed catalog and reads only a current data leader's applied entries.</summary>
internal sealed class CatalogKeyScan : IClusterKeyScan
{
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupCommitters _committers;
    private readonly ILocalCacheSnapshotReader<StoredValue> _reader;
    private readonly INodeLocator _owners;
    private readonly ReplicatedCache _cache;

    internal CatalogKeyScan(
        CatalogHostState catalog,
        ReplicaGroupCommitters committers,
        ILocalCacheSnapshotReader<StoredValue> reader,
        INodeLocator owners,
        ILogicalNamespacedCache<StoredValue> local)
    {
        _catalog = catalog;
        _committers = committers;
        _reader = reader;
        _owners = owners;
        _cache = new ReplicatedCache(local, committers, true);
    }

    public async ValueTask<ClusterScanResponse> ReadAsync(ClusterScanRequest request, CancellationToken cancellationToken)
    {
        if (!ServerCacheName.TryParsePublic(request.CacheName, out var cacheName) ||
            (request.AfterKey.Length != 0 && !CacheKeyValidator.TryValidate(request.AfterKey, out _)))
            throw new ServerCallException(FrameStatus.InvalidArgument, "Invalid scan cache name or key.");

        if (request.GroupId.Length == 0)
            return await ReadRevisionAsync(request, cancellationToken).ConfigureAwait(false);

        if (!Guid.TryParseExact(request.GroupId, "N", out var group) || request.Limit is 0 or > ClusterScanContract.MaximumPageSize || request.Revision == 0)
            throw new ServerCallException(FrameStatus.InvalidArgument, "Invalid scan page.");

        var current = RequireRevision(request);
        if (current.Groups?.HasProof(group) != true)
            throw new ServerCallException(FrameStatus.InvalidArgument, "Unknown scan data group.");

        var leader = _committers.FindAuthorized(request.GroupId) ?? ThrowHelper.Throw<ReplicaGroupCommitter>(ServerOpContract.NoLeaderAuthority());
        await leader.ConfirmReadAsync(cancellationToken).ConfigureAwait(false);
        var prefix = await ReadKeysAsync(request, cacheName, leader, cancellationToken).ConfigureAwait(false);
        _ = RequireRevision(request);
        return ReferenceEquals(_committers.FindAuthorized(request.GroupId), leader)
            ? prefix
            : ThrowHelper.Throw<ClusterScanResponse>(ServerOpContract.NoLeaderAuthority());
    }

    private async ValueTask<ClusterScanResponse> ReadRevisionAsync(ClusterScanRequest request, CancellationToken token)
    {
        var leader = _committers.FindAuthorized(CatalogLogCommand.GroupId) ?? ThrowHelper.Throw<ReplicaGroupCommitter>(ServerOpContract.NoLeaderAuthority());
        await leader.ConfirmReadAsync(token).ConfigureAwait(false);
        return new ClusterScanResponse { Revision = RequireRevision(request).Revision };
    }

    private CatalogCheckpoint RequireRevision(ClusterScanRequest request)
    {
        var current = _catalog.Current ?? ThrowHelper.Throw<CatalogCheckpoint>(ServerOpContract.NoLeaderAuthority());
        var revision = request.Revision;
        var sameCluster = Guid.TryParseExact(request.ClusterId, "N", out var cluster) && cluster == current.ClusterId;
        return (sameCluster, current.Revision < revision || current.Slots == null, revision == 0 || revision == current.Revision, current.Transfers.IsEmpty) switch
        {
            (false, _, _, _) => ThrowHelper.Throw<CatalogCheckpoint>(new ServerCallException(FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail)),
            (true, true, _, _) => ThrowHelper.Throw<CatalogCheckpoint>(ServerOpContract.NoLeaderAuthority()),
            (true, false, false, _) => ThrowHelper.Throw<CatalogCheckpoint>(new ServerCallException(FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail)),
            (true, false, true, false) => ThrowHelper.Throw<CatalogCheckpoint>(new ServerCallException(FrameStatus.Aborted, ClusterScanContract.TransferActiveDetail)),
            _ => current,
        };
    }

    private async ValueTask<ClusterScanResponse> ReadKeysAsync(
        ClusterScanRequest request,
        string cacheName,
        ReplicaGroupCommitter leader,
        CancellationToken token)
    {
        var limit = int.CreateChecked(request.Limit);
        var keys = new SortedSet<string>(StringComparer.Ordinal);
        await foreach (var key in _reader.EnumerateLiveKeysAsync(token).ConfigureAwait(false))
        {
            if (!string.Equals(key.Namespace, cacheName, StringComparison.Ordinal) ||
                string.CompareOrdinal(key.Key, request.AfterKey) <= 0 ||
                !string.Equals(_owners.GetOwner(cacheName, key.Key), request.GroupId, StringComparison.Ordinal))
                continue;

            leader.Applier.SourceAuthority?.RequireServing(cacheName, key.Key);
            _ = keys.Add(key.Key);
            if (keys.Count > limit + 1 && keys.Max is { } last)
                _ = keys.Remove(last);
        }

        var more = keys.Count > limit;
        if (more && keys.Max is { } extra)
            _ = keys.Remove(extra);

        var page = new ClusterScanResponse { Revision = request.Revision, More = more, AfterKey = keys.Max ?? request.AfterKey };
        foreach (var key in keys)
        {
            if (await _cache.GetEntryAsync(cacheName, key, null, token).ConfigureAwait(false) != null)
                page.Keys.Add(key);
        }

        return page;
    }
}
