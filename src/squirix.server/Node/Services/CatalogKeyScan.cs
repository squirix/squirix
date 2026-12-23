using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Fences scan pages by the committed catalog and reads only a current data leader's applied entries.</summary>
internal sealed class CatalogKeyScan : IClusterKeyScan
{
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupCommitters _committers;
    private readonly ICacheOwner<StoredValue> _reader;
    private readonly INodeLocator _owners;
    private readonly ReplicatedCache _cache;

    internal CatalogKeyScan(
        CatalogHostState catalog,
        ReplicaGroupCommitters committers,
        ICacheOwner<StoredValue> reader,
        INodeLocator owners,
        IRequestCache<StoredValue> local)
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

        var current = RequireRevision(_catalog.Current, request);
        if (current.Groups?.HasProof(group) != true || RangeGroupLifecycle.IsRetired(current, group))
            throw new ServerCallException(FrameStatus.InvalidArgument, "Unknown scan data group.");

        var leader = _committers.FindAuthorized(request.GroupId) ?? ThrowHelper.Throw<ReplicaGroupCommitter>(ServerOpContract.NoLeaderAuthority());
        await leader.ConfirmReadAsync(cancellationToken).ConfigureAwait(false);
        var prefix = await ReadKeysAsync(request, cacheName, leader, cancellationToken).ConfigureAwait(false);
        _ = RequireRevision(_catalog.Current, request);
        return ReferenceEquals(_committers.FindAuthorized(request.GroupId), leader)
            ? prefix
            : ThrowHelper.Throw<ClusterScanResponse>(ServerOpContract.NoLeaderAuthority());
    }

    internal static CatalogCheckpoint RequireRevision(CatalogCheckpoint? current, ClusterScanRequest request)
    {
        return current switch
        {
            null => throw new ServerCallException(FrameStatus.Unavailable, ClusterScanContract.CatalogNotReadyDetail),
            _ when !Guid.TryParseExact(request.ClusterId, "N", out var cluster) || cluster != current.ClusterId =>
                throw new ServerCallException(FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail),
            { Ranges: not { Revision: > 0 } } => throw new ServerCallException(FrameStatus.Unavailable, ClusterScanContract.CatalogNotReadyDetail),
            _ when current.Revision < request.Revision => throw new ServerCallException(FrameStatus.Unavailable, ClusterScanContract.CatalogRevisionBehindDetail),
            _ when request.Revision != 0 && request.Revision != current.Revision =>
                throw new ServerCallException(FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail),
            _ when NativeRangeAuthority.HasPendingChanges(current) => throw new ServerCallException(FrameStatus.Aborted, ClusterScanContract.TransferActiveDetail),
            _ => current,
        };
    }

    private async ValueTask<ClusterScanResponse> ReadRevisionAsync(ClusterScanRequest request, CancellationToken token)
    {
        var leader = _committers.FindAuthorized(CatalogLogCommand.GroupId) ?? ThrowHelper.Throw<ReplicaGroupCommitter>(ServerOpContract.NoLeaderAuthority());
        await leader.ConfirmReadAsync(token).ConfigureAwait(false);
        return new ClusterScanResponse { Revision = RequireRevision(_catalog.Current, request).Revision };
    }

    private async ValueTask<ClusterScanResponse> ReadKeysAsync(
        ClusterScanRequest request,
        string cacheName,
        ReplicaGroupCommitter leader,
        CancellationToken token)
    {
        var limit = int.CreateChecked(request.Limit);
        var page = new ClusterScanResponse { Revision = request.Revision, AfterKey = request.AfterKey };
        await foreach (var rawKey in _reader.Inventory.EnumerateScanKeysAsync(cacheName, request.AfterKey, token).ConfigureAwait(false))
        {
            if (!string.Equals(_owners.GetOwner(cacheName, rawKey), request.GroupId, StringComparison.Ordinal))
                continue;

            if (!leader.HasRangeAuthority(cacheName, rawKey))
                throw ServerOpContract.SlotTransferInProgress();
            if (page.Keys.Count == limit)
            {
                page.More = true;
                break;
            }

            page.AfterKey = rawKey;
            if (await _cache.GetEntryAsync(new CacheKey(cacheName, rawKey), token).ConfigureAwait(false) != null)
                page.Keys.Add(rawKey);
        }

        return page;
    }
}
