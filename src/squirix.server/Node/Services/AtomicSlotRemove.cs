using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Commits a validated multi-key deletion as one serialized data-log operation.</summary>
internal sealed class AtomicSlotRemove : IAtomicSlotRemove
{
    private readonly ReplicaGroupCommitters _committers;
    private readonly INodeLocator _owners;
    private readonly IClusterDirectAuthority _direct;
    private readonly bool _range;

    internal AtomicSlotRemove(ReplicaGroupCommitters committers, INodeLocator owners, IClusterDirectAuthority direct, bool range = false)
    {
        _committers = committers;
        _owners = owners;
        _direct = direct;
        _range = range;
    }

    public async ValueTask<AtomicRemoveResponse> RemoveAsync(AtomicRemoveRequest request, ICacheRequestContext call, CancellationToken token)
    {
        if (!ServerCacheName.TryParsePublic(request.CacheName, out var cacheName))
            throw new ServerCallException(FrameStatus.InvalidArgument, "Invalid atomic remove cache name.");
        if (request.OperationId.Length == 0)
            throw ServerOpContract.OperationIdRequired();

        var keys = ReplicaAtomicRemove.ValidateKeys(request.Keys, _range);
        var group = _owners.GetOwner(cacheName, keys[0]);
        await RequireOneOwnerAsync(keys, cacheName, group, call, token).ConfigureAwait(false);
        var current = _committers.FindAuthorized(group) ?? ThrowHelper.Throw<ReplicaGroupCommitter>(ServerOpContract.NoLeaderAuthority());
        var encoded = ReplicaAtomicRemove.EncodeKeys(keys);
        var fingerprint = ReplicaOperationFingerprints.RemoveMany(request.OperationId, cacheName, keys, encoded);
        var command = new ReplicaAtomicRemove.Request(request.OperationId, cacheName, keys, encoded, fingerprint, _owners);
        var removed = await current.CommitAsync(
            new ReplicaStateCommitRequest<ReplicaAtomicRemove.Request>(
                (cacheName, request.OperationId, keys[0]),
                command,
                static change => change.Fingerprint,
                static (factory, change, index, stopping) => factory.AtomicRemovals.PrepareAsync(change, index, stopping))
            {
                CommitAlone = true,
            },
            ReplicaAtomicRemove.DecodeRemoved,
            token,
            call.LogScope).ConfigureAwait(false);
        return new AtomicRemoveResponse { Removed = uint.CreateChecked(removed) };
    }

    private async ValueTask RequireOneOwnerAsync(string[] keys, string cacheName, string group, ICacheRequestContext call, CancellationToken token)
    {
        foreach (var key in keys)
        {
            if (!string.Equals(_owners.GetOwner(cacheName, key), group, StringComparison.Ordinal))
                throw ServerOpContract.SlotTransferInProgress();
        }

        if (call.ClusterDirectHint is { } hint)
        {
            foreach (var key in keys)
                await _direct.EnsureLocalAsync(cacheName, key, group, hint, token).ConfigureAwait(false);
        }
        else if (!string.Equals(call.RequiredLocalGroup, group, StringComparison.Ordinal))
        {
            throw ServerOpContract.SlotTransferInProgress();
        }
    }
}
