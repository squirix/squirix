using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Validates the same serving generation on both sides of a local lookup, including misses.</summary>
[Immutable]
internal readonly struct ReplicaReadLookup
{
    private readonly string _cacheName;
    private readonly ClusterDirectHint? _direct;
    private readonly IRequestCache<StoredValue> _inner;
    private readonly string _key;
    private readonly ReplicaGroupCommitter? _leader;
    private readonly ReplicaGroupCommitPipeline? _pipeline;
    private readonly RangeServingPrefix? _range;

    internal ReplicaReadLookup(IRequestCache<StoredValue> inner, string cacheName, string key, ReplicaGroupCommitter? leader, ClusterDirectHint? direct = null)
    {
        _inner = inner;
        _cacheName = cacheName;
        _key = key;
        _leader = leader;
        _pipeline = leader?.RunningPipeline;
        _direct = direct;
        _range = leader?.Applier.RangePrefix;
    }

    internal ValueTask<NodeCacheEntry<StoredValue>?> GetEntryAsync(CancellationToken token) =>
        _leader == null ? _inner.GetEntryAsync(new CacheKey(_cacheName, _key), token) : GetEntryFencedAsync(token);

    internal ValueTask<NodeCacheValueRead<StoredValue>> GetValueWithDeadlineAsync(CancellationToken token) =>
        _leader == null ? _inner.GetValueWithDeadlineAsync(new CacheKey(_cacheName, _key), token) : GetValueWithDeadlineFencedAsync(token);

    internal bool IsEntryExpired(NodeCacheEntry<StoredValue>? entry, TimeProvider clock)
    {
        if (entry?.ExpiresUtc == null)
            return false;

        var expired = IsExpired(entry.ExpiresUtc, clock);
        return !expired && _pipeline?.ExpiryQuorum != null && !entry.HasObservation
            ? throw ServerOpContract.ExpirationPending(new InvalidOperationException("The deadline changed sides during the read."))
            : expired;
    }

    internal bool IsExpired(DateTime? deadline, TimeProvider clock)
    {
        if (deadline == null)
            return false;

        var now = clock.GetUtcNow().UtcDateTime;
        _pipeline?.ExpiryQuorum?.RequireAgreement(deadline, now);
        return deadline <= now;
    }

    private RangeServingPrefix? BeginLookup()
    {
        // ReadIndex is a lower bound. Only ordinary mutations preserve the control
        // boundary. Pin the exact applied generation for the entire local lookup.
        var prefix = _leader!.Applier.RangePrefix;
        var expected = _range;
        if (_range != null && prefix != null && ReferenceEquals(_range.ControlPrefix, prefix.ControlPrefix) && prefix.Image.Applied.Term == _range.Image.Applied.Term &&
            prefix.Image.Applied.Index >= _range.Image.Applied.Index)
            expected = prefix;

        RequireCurrent(expected);
        return expected;
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<NodeCacheEntry<StoredValue>?> GetEntryFencedAsync(CancellationToken token)
    {
        var prefix = BeginLookup();
        var entry = await _inner.GetEntryAsync(new CacheKey(_cacheName, _key), token).ConfigureAwait(false);
        RequireCurrent(prefix);
        if (prefix == null || entry?.ExpiresUtc is not { } deadline)
            return entry;

        var clock = _leader!.Clock;
        var now = clock.GetUtcNow().UtcDateTime;
        if (deadline <= now || _pipeline?.ExpiryQuorum is not { } quorum)
            return prefix.ForDeadlineRead(entry, now);

        var observed = await quorum.ObserveReadAsync(entry, clock, token, prefix).ConfigureAwait(false);
        RequireCurrent(prefix);
        return observed;
    }

    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    private async ValueTask<NodeCacheValueRead<StoredValue>> GetValueWithDeadlineFencedAsync(CancellationToken token)
    {
        var prefix = BeginLookup();
        var read = await _inner.GetValueWithDeadlineAsync(new CacheKey(_cacheName, _key), token).ConfigureAwait(false);
        RequireCurrent(prefix);
        return read;
    }

    private bool HasCurrentSourceFence() => _leader is { IsStopping: false } && _pipeline?.VotingConfiguration is { } voting &&
                                            ReferenceEquals(_pipeline, _leader.RunningPipeline) && _leader.Applier.ServingRangePrefix is { } current &&
                                            current.Image.Configuration == voting.Index && current.Image.Applied.Term == _pipeline.Term &&
                                            current.HasSourceFence(_cacheName, _key) && current.Image.Applied.Index == _leader.Applier.AppliedIndex &&
                                            ReferenceEquals(current, _leader.Applier.ServingRangePrefix) && ReferenceEquals(_pipeline, _leader.RunningPipeline) &&
                                            _leader.Election?.ReadRoute() is { HasAuthority: true } route && route.Term == _pipeline.Term && !_leader.IsStopping;

    private void RequireCurrent(RangeServingPrefix? expected)
    {
        if (_leader is not { IsStopping: false })
            throw ServerOpContract.ReadQuorumUnconfirmed();

        var current = _leader.Applier.RangePrefix;
        if (!ReferenceEquals(expected, current) || !_leader.HasRangeAuthority(_cacheName, _key, _direct) || _pipeline == null ||
            !ReferenceEquals(_pipeline, _leader.RunningPipeline) || _leader.Election?.ReadRoute() is not { HasAuthority: true } route || route.Term != _pipeline.Term ||
            _leader.IsStopping)
        {
            // A freeze can land after ReadIndex. Use the latest applied fence only to classify
            // the refusal. It must never authorize a lookup bound to an older generation.
            if (HasCurrentSourceFence())
                throw ServerOpContract.SlotTransferInProgress();

            var reason = "lookup-authority";
            if (!ReferenceEquals(expected, current))
                reason = ReferenceEquals(expected?.ControlPrefix, current?.ControlPrefix) ? "lookup-data-advanced" : "lookup-control-changed";
            ReplicaCommitLog.ReadRefused(_leader.Log, _leader.GroupId, _pipeline?.Term ?? 0, reason, expected?.Image.Applied.Index ?? 0, _leader.Applier.AppliedIndex);

            throw ServerOpContract.ReadQuorumUnconfirmed();
        }
    }
}
