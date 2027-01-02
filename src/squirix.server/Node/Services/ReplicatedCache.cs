using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Replicated owner-local cache: reads stay local, mutations commit through the led group that owns their key.</summary>
/// <remarks>
/// Under quorum reads, a read first fences on the leader of the group that owns its key: a read index confirmed by a majority in the led
/// term and applied to memory, so the local read observes every write committed before it arrived. Without them reads are not fenced.
/// Storage keeps an entry past its deadline until a committed record removes it, and only the leader decides expiry. A read that finds
/// its entry past the deadline on the leader clock commits the tombstone of the entry before it reports the miss, so no replica reports
/// the key absent before the group agrees it is; when the tombstone cannot commit, the read is refused retryably.
/// This layer sits between memory admission and the local chain on activated hosts only.
/// Remote-owned keys never reach it (the ownership guard above refuses them, and the gRPC adapter forwards
/// them to their owner), and RF=1 hosts never register it, preserving the single-copy path byte for byte.
/// </remarks>
[Immutable]
internal sealed class ReplicatedCache : IRequestCache<StoredValue>
{
    private readonly ReplicaGroupCommitters _committers;
    private readonly IRequestCache<StoredValue> _inner;
    private readonly bool _quorumReads;

    /// <summary>Initializes a new instance of the <see cref="ReplicatedCache" /> class.</summary>
    /// <param name="inner">Local cache pipeline used for reads and ordered applies.</param>
    /// <param name="committers">The serialized replicated committers of the led groups.</param>
    /// <param name="quorumReads">Whether reads fence on the elected leader of their group; only for groups led by election.</param>
    internal ReplicatedCache(IRequestCache<StoredValue> inner, ReplicaGroupCommitters committers, bool quorumReads = false)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(committers);
        _inner = inner;
        _committers = committers;
        _quorumReads = quorumReads;
    }

    /// <inheritdoc />
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<NodeCacheAddOrGetResult<StoredValue>> AddOrGetAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<StoredValue> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;

        var committer = _committers.ForKey(cacheName, key);
        var live = await ExistingForAddAsync(committer, operationId, cacheName, key, cancellationToken).ConfigureAwait(false);
        if (live == null && await committer.CommitTryAddAsync(operationId, cacheName, key, entry, cancellationToken, request?.LogScope, request?.ClusterDirectHint)
                                           .ConfigureAwait(false))
            return new NodeCacheAddOrGetResult<StoredValue>(true, default);

        var observed = live == null ? await GetValueAsync(cacheKey, cancellationToken, request).ConfigureAwait(false) : new NodeCacheValueResult<StoredValue>(true, live.Value);
        return new NodeCacheAddOrGetResult<StoredValue>(false, observed);
    }

    /// <inheritdoc />
    /// <exception cref="ServerCallException">
    /// The entry expired and its tombstone could not commit: Unavailable, retryable. Under quorum reads, also the refusal of a read this
    /// node may not serve as the leader of the group, or whose read index no majority confirmed in time; nothing was read. Without them, a read
    /// of the group this node leads statically is refused (Unavailable) while its copy is not complete.
    /// </exception>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<NodeCacheEntry<StoredValue>?> GetEntryAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;

        var fence = await FenceReadAsync(cacheName, key, cancellationToken, request?.ClusterDirectHint).ConfigureAwait(false);
        var entry = await fence.GetEntryAsync(cancellationToken).ConfigureAwait(false);
        if (!fence.IsEntryExpired(entry, _committers.Clock))
            return entry;

        entry = await ExpireAsync(cacheName, key, request?.ClusterDirectHint, cancellationToken).ConfigureAwait(false);
        if (entry?.ExpiresUtc == null || _committers.ForKey(cacheName, key).Registry.EntryPolicy.RangeCluster == null)
            return entry;

        // A concurrent replacement won the expiry race. Observe its lifetime under a new read fence.
        fence = await FenceReadAsync(cacheName, key, cancellationToken, request?.ClusterDirectHint).ConfigureAwait(false);
        entry = await fence.GetEntryAsync(cancellationToken).ConfigureAwait(false);
        return fence.IsEntryExpired(entry, _committers.Clock)
            ? throw ServerOpContract.ExpirationPending(new InvalidOperationException("The replacement passed its deadline during the read."))
            : entry;
    }

    /// <inheritdoc />
    /// <exception cref="ServerCallException">
    /// The entry expired and its tombstone could not commit: Unavailable, retryable. Also every refusal <see cref="GetEntryAsync" /> makes
    /// before it reads.
    /// </exception>
    /// <remarks>Reads the value and the deadline of a live entry without building the entry; only an expired entry is read whole, by the tombstone decision.</remarks>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<NodeCacheValueResult<StoredValue>> GetValueAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;

        var fence = await FenceReadAsync(cacheName, key, cancellationToken, request?.ClusterDirectHint).ConfigureAwait(false);
        var read = await fence.GetValueWithDeadlineAsync(cancellationToken).ConfigureAwait(false);
        if (!fence.IsExpired(read.ExpiresUtc, _committers.Clock))
            return new NodeCacheValueResult<StoredValue>(read.Found, read.Value);

        var entry = await ExpireAsync(cacheName, key, request?.ClusterDirectHint, cancellationToken).ConfigureAwait(false);
        return entry == null ? default : new NodeCacheValueResult<StoredValue>(true, entry.Value);
    }

    /// <inheritdoc />
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<NodeCacheValueRead<StoredValue>> GetValueWithDeadlineAsync(CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;

        var fence = await FenceReadAsync(cacheName, key, cancellationToken, request?.ClusterDirectHint).ConfigureAwait(false);
        var read = await fence.GetValueWithDeadlineAsync(cancellationToken).ConfigureAwait(false);
        if (!fence.IsExpired(read.ExpiresUtc, _committers.Clock))
            return read;

        var entry = await ExpireAsync(cacheName, key, request?.ClusterDirectHint, cancellationToken).ConfigureAwait(false);
        return entry == null ? default : new NodeCacheValueRead<StoredValue>(true, entry.Value, entry.ExpiresUtc);
    }

    /// <inheritdoc />
    public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return new ValueTask<bool>(
            _committers.ForKey(cacheName, key).CommitRemoveAsync(operationId, cacheName, key, cancellationToken, request?.LogScope, request?.ClusterDirectHint));
    }

    /// <inheritdoc />
    public ValueTask<bool> RemoveExpirationAsync(string operationId, CacheKey cacheKey, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return new ValueTask<bool>(
            _committers.ForKey(cacheName, key).CommitRemoveExpirationAsync(operationId, cacheName, key, cancellationToken, request?.LogScope, request?.ClusterDirectHint));
    }

    /// <inheritdoc />
    public ValueTask SetEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<StoredValue> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;

        return new ValueTask(
            _committers.ForKey(cacheName, key).CommitSetAsync(operationId, cacheName, key, entry, cancellationToken, request?.LogScope, request?.ClusterDirectHint));
    }

    /// <inheritdoc />
    public ValueTask<bool> TouchAsync(string operationId, CacheKey cacheKey, TimeSpan expiration, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        return new ValueTask<bool>(
            _committers.ForKey(cacheName, key).CommitTouchAsync(operationId, cacheName, key, expiration, cancellationToken, request?.LogScope, request?.ClusterDirectHint));
    }

    /// <inheritdoc />
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<bool> TryAddEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<StoredValue> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;

        var committer = _committers.ForKey(cacheName, key);
        var live = await ExistingForAddAsync(committer, operationId, cacheName, key, cancellationToken).ConfigureAwait(false);
        return live == null && await committer.CommitTryAddAsync(operationId, cacheName, key, entry, cancellationToken, request?.LogScope, request?.ClusterDirectHint)
                                              .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public ValueTask<bool> TryReplaceEntryAsync(
        string operationId,
        CacheKey cacheKey,
        NodeCacheEntry<StoredValue> entry,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;

        return new ValueTask<bool>(
            _committers.ForKey(cacheName, key).CommitReplaceEntryAsync(operationId, cacheName, key, entry, cancellationToken, request?.LogScope, request?.ClusterDirectHint));
    }

    /// <inheritdoc />
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    public async ValueTask<bool> UpdateAsync(string operationId, CacheKey cacheKey, StoredValue value, CancellationToken cancellationToken, ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;

        var committer = _committers.ForKey(cacheName, key);
        if (committer.Registry.EntryPolicy.RangeCluster is not null || await PeekEntryAsync(cacheName, key, cancellationToken).ConfigureAwait(false) != null ||
            committer.Registry.HasRecordedOutcome(committer.GroupId, cacheName, operationId))
            return await committer.CommitUpdateAsync(operationId, cacheName, key, in value, cancellationToken, request?.LogScope, request?.ClusterDirectHint).ConfigureAwait(false);
        var confirmed = await PeekFencedEntryAsync(cacheName, key, cancellationToken).ConfigureAwait(false);
        return (confirmed.Live != null || confirmed.ExpiryPending || committer.Registry.HasRecordedOutcome(committer.GroupId, cacheName, operationId)) && await committer
           .CommitUpdateAsync(operationId, cacheName, key, in value, cancellationToken, request?.LogScope, request?.ClusterDirectHint).ConfigureAwait(false);
    }

    /// <summary>Reads an adapter entry, serializing sliding access through the group commit gate.</summary>
    /// <param name="operationId">Client operation identifier for Refresh.</param>
    /// <param name="cacheKey">Target cache key.</param>
    /// <param name="refresh">Whether to omit the payload from the result.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <param name="request">Explicit request log correlation context.</param>
    /// <returns>The value observed by Get, if any.</returns>
    internal async ValueTask<ReadOnlyMemory<byte>?> AccessDistributedAsync(
        string operationId,
        CacheKey cacheKey,
        bool refresh,
        CancellationToken cancellationToken,
        ICacheRequestContext? request = null)
    {
        var cacheName = cacheKey.Namespace;
        var key = cacheKey.Key;
        var committer = _committers.ForKey(cacheName, key);
        if (refresh && NeedsReceipt(committer, cacheName, operationId))
        {
            return await committer.CommitDistributedAccessAsync(operationId, cacheName, key, refresh, cancellationToken, request?.LogScope, request?.ClusterDirectHint)
                                  .ConfigureAwait(false);
        }

        var entry = await GetEntryAsync(cacheKey, cancellationToken, request).ConfigureAwait(false);

        // A previous renewal can be retained after replacement, deletion or transfer. Its receipt
        // proves the effect, not the original bytes. Check it even on the read-only fast paths.
        if (!refresh && NeedsReceipt(committer, cacheName, operationId))
        {
            var read = new ReplicaDistributedAccessRequest(operationId, cacheName, key, false) { DirectHint = request?.ClusterDirectHint };
            if (committer.TryReplayRetained(read))
                _ = read.OutcomeOrThrow();
        }

        if (refresh && committer.Registry.HasRecordedOutcome(committer.GroupId, cacheName, operationId))
        {
            return await committer.CommitDistributedAccessAsync(operationId, cacheName, key, refresh, cancellationToken, request?.LogScope, request?.ClusterDirectHint)
                                  .ConfigureAwait(false);
        }

        if (entry == null)
            return null;

        var payload = DistributedCacheAccess.ReadPayload(entry.Value, out var policy);
        var readOnlyResult = refresh ? default(ReadOnlyMemory<byte>?) : payload;
        if (policy.SlidingTicks == null)
            return readOnlyResult;
        if (committer.Registry.EntryPolicy.IsDynamic)
        {
            return await committer.CommitDistributedAccessAsync(operationId, cacheName, key, refresh, cancellationToken, request?.LogScope, request?.ClusterDirectHint)
                                  .ConfigureAwait(false);
        }

        var (_, renewTo, expired) = DistributedCacheAccess.Decide(entry, committer.Clock.GetUtcNow().UtcDateTime);
        return expired || renewTo != null
            ? await committer.CommitDistributedAccessAsync(operationId, cacheName, key, refresh, cancellationToken, request?.LogScope, request?.ClusterDirectHint)
                             .ConfigureAwait(false)
            : readOnlyResult;

        static bool NeedsReceipt(ReplicaGroupCommitter group, string cache, string id)
        {
            return group.Registry.EntryPolicy.RangeCluster is not null || group.Registry.HasRecordedOutcome(group.GroupId, cache, id);
        }
    }

    /// <summary>Fences a read: under quorum reads on the read index of the leader of the group that owns the key, otherwise on the seeding of the copy.</summary>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="cancellationToken">Cancellation token for this read.</param>
    /// <param name="direct">Native routing proof retained until lookup.</param>
    /// <returns>A lookup bound to the source generation and leadership observed before confirming the read.</returns>
    internal ValueTask<ReplicaReadLookup> FenceReadAsync(string cacheName, string key, CancellationToken cancellationToken, ClusterDirectHint? direct = null) =>
        !_quorumReads && direct?.Range == null && _committers.OwnSeeded
            ? ValueTask.FromResult(new ReplicaReadLookup(_inner, cacheName, key, null))
            : ConfirmFenceAsync(cacheName, key, direct, cancellationToken);

    /// <summary>Tells whether a member of the group that owns a key recently reported critical memory pressure, so a write must not grow the group.</summary>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <returns><see langword="true" /> while a member's report is within its lifetime.</returns>
    internal bool HasMemberPressure(string cacheName, string key) => _committers.HasMemberPressure(cacheName, key);

    /// <summary>Reads the stored entry of a key without deciding its expiry: an entry past its deadline on the leader clock reads as absent.</summary>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The live entry, or <see langword="null" /> when the key is absent or expired.</returns>
    /// <remarks>
    /// Never commits a tombstone, so a caller around a write (memory admission) cannot turn a committed write into a
    /// refused read; the write itself folds the expiry of the key into its decision. The read is not fenced: it may be stale on a leader
    /// cut off from its followers, so an answer given to a caller comes from <see cref="PeekFencedEntryAsync" />.
    /// </remarks>
    internal async ValueTask<NodeCacheEntry<StoredValue>?> PeekEntryAsync(string cacheName, string key, CancellationToken cancellationToken)
    {
        var entry = await _inner.GetEntryAsync(new CacheKey(cacheName, key), cancellationToken).ConfigureAwait(false);
        return IsExpired(entry?.ExpiresUtc) ? null : entry;
    }

    /// <summary>Reads the stored entry of a key after the fence a read makes, telling a live entry from one whose expiry is pending.</summary>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The live entry, or none with whether the stored entry is past its deadline on the leader clock.</returns>
    /// <exception cref="ServerCallException">Every refusal <see cref="GetEntryAsync" /> makes before it reads: nothing was read.</exception>
    /// <remarks>
    /// Never commits a tombstone, as <see cref="PeekEntryAsync" />. One read and one clock reading decide all three states, so memory
    /// admission hands the write of an expired key to the committer, which folds the expiry into its record, instead of answering absent.
    /// </remarks>
    [AsyncMethodBuilder(typeof(PoolingAsyncValueTaskMethodBuilder<>))]
    internal async ValueTask<NodeCacheEntryPeek<StoredValue>> PeekFencedEntryAsync(string cacheName, string key, CancellationToken cancellationToken)
    {
        var fence = await FenceReadAsync(cacheName, key, cancellationToken).ConfigureAwait(false);
        var entry = await fence.GetEntryAsync(cancellationToken).ConfigureAwait(false);
        return new NodeCacheEntryPeek<StoredValue>(entry, fence.IsEntryExpired(entry, _committers.Clock));
    }

    private async ValueTask<ReplicaReadLookup> ConfirmFenceAsync(string cacheName, string key, ClusterDirectHint? direct, CancellationToken cancellationToken)
    {
        if (!_quorumReads && direct?.Range == null)
        {
            await _committers.EnsureSeededAsync(cancellationToken).ConfigureAwait(false);
            return new ReplicaReadLookup(_inner, cacheName, key, null);
        }

        var committer = _committers.ForKey(cacheName, key);
        var fence = new ReplicaReadLookup(_inner, cacheName, key, committer, direct);
        await committer.ConfirmReadAsync(cancellationToken).ConfigureAwait(false);
        return fence;
    }

    private async ValueTask<NodeCacheEntry<StoredValue>?> ExistingForAddAsync(
        ReplicaGroupCommitter committer,
        string operationId,
        string cacheName,
        string key,
        CancellationToken cancellationToken)
    {
        // A no-op can answer without appending only after the read fence. The fence can apply a
        // previously committed operation ID, in which case the committer must replay its outcome.
        if (committer.Registry.EntryPolicy.RangeCluster is not null || await PeekEntryAsync(cacheName, key, cancellationToken).ConfigureAwait(false) == null ||
            committer.Registry.HasRecordedOutcome(committer.GroupId, cacheName, operationId))
            return null;

        var confirmed = await PeekFencedEntryAsync(cacheName, key, cancellationToken).ConfigureAwait(false);
        return committer.Registry.HasRecordedOutcome(committer.GroupId, cacheName, operationId) ? null : confirmed.Live;
    }

    /// <summary>Expires the key on the leader and reports what the committed decision leaves.</summary>
    /// <param name="cacheName">Target cache name.</param>
    /// <param name="key">Target key.</param>
    /// <param name="direct">Native routing proof for this read.</param>
    /// <param name="cancellationToken">Cancellation token for this read.</param>
    /// <returns><see langword="null" /> once the tombstone is committed; the entry when the leader finds it live and its deadline has not passed since.</returns>
    /// <exception cref="ServerCallException">The tombstone could not commit: Unavailable with the expiration-pending detail.</exception>
    private async Task<NodeCacheEntry<StoredValue>?> ExpireAsync(string cacheName, string key, ClusterDirectHint? direct, CancellationToken cancellationToken)
    {
        // A routed request must preserve its ownership redirect. An expired local lookup,
        // however, has already read the entry even if authority is lost before selecting the writer.
        var committer = direct?.Range != null ? _committers.ForKey(cacheName, key) : null;
        if (committer?.HasRangeAuthority(cacheName, key, direct) == false)
            throw ServerOpContract.SlotTransferInProgress();

        NodeCacheEntry<StoredValue>? entry;
        try
        {
            committer ??= _committers.ForKey(cacheName, key);
            entry = await committer.ExpireAsync(cacheName, key, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception error)
        {
            // Whatever stopped the tombstone, the key is not absent until the group commits it, and it is not live either.
            throw ServerOpContract.ExpirationPending(error);
        }

        // A live answer waits for its batch, so the deadline may pass meanwhile: such an entry is neither live nor tombstoned yet.
        if (direct?.Range != null && !committer.HasRangeAuthority(cacheName, key, direct))
            throw ServerOpContract.SlotTransferInProgress();

        if (entry?.ExpiresUtc is not { } deadline)
            return entry;

        var now = _committers.Clock.GetUtcNow().UtcDateTime;
        return deadline <= now
            ? throw ServerOpContract.ExpirationPending(new InvalidOperationException("The entry passed its deadline while the batch that found it live was committing."))
            : committer.Applier.ServingRangePrefix?.ForDeadlineRead(entry, now) ?? entry;
    }

    /// <summary>Tells whether the leader clock has passed the deadline of a stored entry.</summary>
    /// <param name="expiresUtc">The deadline of the stored entry, or <see langword="null" /> for none or no entry.</param>
    /// <returns><see langword="true" /> when the entry has a deadline at or before the leader clock.</returns>
    private bool IsExpired(DateTime? expiresUtc) => expiresUtc is { } deadline && deadline.Ticks <= _committers.Clock.GetUtcNow().UtcDateTime.Ticks;
}
