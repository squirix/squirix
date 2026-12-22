using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Validates the same serving generation on both sides of a local lookup, including misses.</summary>
[Immutable]
internal readonly struct ReplicaReadLookup
{
    private readonly IRequestCache<StoredValue> _inner;
    private readonly string _cacheName;
    private readonly string _key;
    private readonly ReplicaGroupCommitter? _leader;
    private readonly ReplicaGroupCommitPipeline? _pipeline;
    private readonly ClusterDirectHint? _direct;
    private readonly ReplicaSourceHandoffSlot? _generation;
    private readonly RangeServingPrefix? _range;
    private readonly int _slot;

    internal ReplicaReadLookup(IRequestCache<StoredValue> inner, string cacheName, string key, ReplicaGroupCommitter? leader, ClusterDirectHint? direct = null)
    {
        _inner = inner;
        _cacheName = cacheName;
        _key = key;
        _leader = leader;
        _pipeline = leader?.RunningPipeline;
        _direct = direct;
        _range = leader?.Applier.RangePrefix;
        if (leader?.Applier.SourceAuthority is { } authority)
        {
            _slot = RedisHashSlot.GetSlot(key);
            _generation = authority.Read(_slot);
        }
    }

    internal ValueTask<NodeCacheEntry<StoredValue>?> GetEntryAsync(CancellationToken token) =>
        _leader == null ? _inner.GetEntryAsync(new CacheKey(_cacheName, _key), token) : GetEntryFencedAsync(token);

    internal ValueTask<NodeCacheValueRead<StoredValue>> GetValueWithDeadlineAsync(CancellationToken token) =>
        _leader == null ? _inner.GetValueWithDeadlineAsync(new CacheKey(_cacheName, _key), token) : GetValueWithDeadlineFencedAsync(token);

    internal bool IsExpired(DateTime? deadline, TimeProvider clock)
    {
        if (deadline == null)
            return false;

        var now = clock.GetUtcNow().UtcDateTime;
        _pipeline?.ExpiryQuorum?.RequireAgreement(deadline, now);
        return deadline <= now;
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<NodeCacheEntry<StoredValue>?> GetEntryFencedAsync(CancellationToken token)
    {
        RequireCurrent();
        var entry = await _inner.GetEntryAsync(new CacheKey(_cacheName, _key), token).ConfigureAwait(false);
        RequireCurrent();
        return entry;
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<NodeCacheValueRead<StoredValue>> GetValueWithDeadlineFencedAsync(CancellationToken token)
    {
        RequireCurrent();
        var read = await _inner.GetValueWithDeadlineAsync(new CacheKey(_cacheName, _key), token).ConfigureAwait(false);
        RequireCurrent();
        return read;
    }

    private void RequireCurrent()
    {
        if (_leader?.Applier.SourceAuthority is { } authority)
        {
            // A return to this group can make Blocks false again. It never restores a previous slot generation.
            if (!ReferenceEquals(authority.Read(_slot), _generation))
                throw ServerOpContract.SlotTransferInProgress();

            authority.RequireServing(_cacheName, _key);
        }

        if (_leader == null || !ReferenceEquals(_range, _leader.Applier.RangePrefix) || !_leader.HasRangeAuthority(_cacheName, _key, _direct) ||
            _pipeline == null || !ReferenceEquals(_pipeline, _leader.RunningPipeline) ||
            _leader.Election?.ReadRoute() is not { HasAuthority: true } route || route.Term != _pipeline.Term)
        {
            // A durable freeze denies the lookup even with a healthy quorum. Distinguish it
            // only after the complete serving check has already rejected the read.
            if (_range != null && ReferenceEquals(_range, _leader?.Applier.RangePrefix) && _range.HasSourceFence(_cacheName, _key))
                throw ServerOpContract.SlotTransferInProgress();

            throw ServerOpContract.ReadQuorumUnconfirmed();
        }
    }
}
