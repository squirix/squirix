using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Endpoint;

/// <summary>Coordinates admitted adapter access at the routed owner.</summary>
[Immutable]
internal sealed class NodeDistributedCacheAccess : IDistributedCacheAccess
{
    private readonly IBackpressureClientIdResolver _clients;
    private readonly JournalLoggingCacheDecorator<StoredValue>? _durable;
    private readonly IBackpressureGate _gate;
    private readonly IRequestCache<StoredValue> _local;
    private readonly ICacheOwner<StoredValue> _physical;

    internal NodeDistributedCacheAccess(
        IRequestCache<StoredValue> local,
        ICacheOwner<StoredValue> physical,
        JournalLoggingCacheDecorator<StoredValue>? durable,
        IBackpressureGate gate,
        IBackpressureClientIdResolver clients)
    {
        _local = local;
        _physical = physical;
        _durable = durable;
        _gate = gate;
        _clients = clients;
    }

    /// <inheritdoc />
    public async ValueTask<ReadOnlyMemory<byte>?> AccessAsync(
        string operationId,
        string cacheName,
        string key,
        bool refresh,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var operation = refresh ? CacheOperationNames.Touch : CacheOperationNames.Get;
        var (admission, lease) = await InboundAdmission.AcquireIfNeededAsync(_gate, CacheOperationNames.CacheTransport, operation, _clients, request, cancellationToken)
                                                       .ConfigureAwait(false);
        if (!admission.IsAccepted)
            throw ServerOpContract.TooManyRequests(admission.RejectReason ?? "unknown").ToServerCallException();

        using (lease)
        {
            var cacheKey = new CacheKey(cacheName, key);
            if (_local is not ReplicatedCache replicated)
                return await AccessSingleAsync(cacheKey, refresh, request?.LogScope, cancellationToken).ConfigureAwait(false);

            operationId = RpcMutationContracts.RequireOperationId(operationId);
            return await replicated.AccessDistributedAsync(operationId, cacheKey, refresh, cancellationToken, request).ConfigureAwait(false);
        }
    }

    private async ValueTask<ReadOnlyMemory<byte>?> AccessSingleAsync(CacheKey cacheKey, bool refresh, object? scope, CancellationToken cancellationToken)
    {
        var entry = await _local.GetEntryAsync(cacheKey, cancellationToken).ConfigureAwait(false);
        if (entry == null)
            return null;

        var payload = DistributedCacheAccess.ReadPayload(entry.Value, out var policy);
        var result = refresh ? default(ReadOnlyMemory<byte>?) : payload;
        if (policy.SlidingTicks != null && !_physical.CanReadWithoutRenewal(entry))
        {
            result = _durable is { } durable
                ? await durable.DistributedAccess.AccessDistributedAsync(string.Empty, cacheKey, refresh, cancellationToken, scope).ConfigureAwait(false)
                : _physical.AccessDistributed(cacheKey, refresh, cancellationToken);
        }

        return result;
    }
}
