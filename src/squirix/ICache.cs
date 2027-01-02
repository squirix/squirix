using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix;

/// <summary>Consumer-facing API for a strongly typed string-keyed cache implemented by Squirix.</summary>
/// <typeparam name="T">The value type stored in the cache.</typeparam>
/// <remarks>
/// Application code should consume <see cref="ICache{T}" /> rather than implement it directly.
/// Expired entries are treated as absent by all read and mutation methods.
/// When <c language="csharp">options</c> is <see langword="null" />, or <see cref="CacheEntryOptions" /> specifies neither
/// <see cref="CacheEntryOptions.Expiration" /> nor <see cref="CacheEntryOptions.ExpiresAt" />, the write stores the entry
/// without expiration metadata and the entry does not expire by TTL. <see cref="SetAsync" /> without expiration therefore
/// clears any TTL the key had before: the overwritten entry becomes non-expiring.
/// </remarks>
public interface ICache<T>
{
    /// <summary>Adds a new value for the key and throws if a live entry already exists.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="value">Value to store.</param>
    /// <param name="options">Entry options. When <see langword="null" /> or without expiration fields, the entry does not expire by TTL.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the value has been added.</returns>
    /// <exception cref="CacheConflictException">Thrown when a live entry already exists for <paramref name="key" />.</exception>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    Task AddAsync(string key, T? value, CacheEntryOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>Clears this cache across the serving groups of a dynamic cluster.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Each serving group's acknowledged removal count and first failure, when present.</returns>
    /// <remarks>
    /// A metadata quorum confirms a stable routing revision before removals begin. An active transfer prevents a new clear from starting.
    /// Groups proceed independently under their current authority. Check each group for failures or ambiguous mutations.
    /// Keys written concurrently may remain, and cancellation can occur after some removals have committed.
    /// </remarks>
    /// <exception cref="NotSupportedException">This cache implementation does not support dynamic cluster clear.</exception>
    Task<ImmutableArray<CacheClearGroupResult>> ClearAsync(CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This cache does not support cluster clear.");

    /// <summary>Gets a full entry with presence information. Expired entries are returned as not found.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An entry lookup result.</returns>
    Task<CacheEntryResult<T>> GetEntryAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>Gets expiration information for the key. Expired entries are returned as not found.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>An expiration lookup result.</returns>
    /// <remarks>
    /// In a dynamic cluster, the remaining duration is estimated at the server read. The leader uses its clock inside
    /// the interval supported by the voters and the upper bound outside it. A disputed deadline or insufficient
    /// timing evidence can make the request temporarily unavailable. Delivery time consumes part of the duration.
    /// </remarks>
    Task<CacheExpirationResult> GetExpirationAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>Reads independent keys and returns their results in input order.</summary>
    /// <param name="keys">Keys to read. Duplicate positions are retained.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A result or error for each key, in input order.</returns>
    /// <remarks>Each read uses the point-operation consistency policy. The batch does not represent a single snapshot.</remarks>
    /// <exception cref="NotSupportedException">This cache implementation does not support batches.</exception>
    Task<IReadOnlyList<CacheBatchItemResult<CacheValueResult<T>>>> GetManyAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This cache does not support batches.");

    /// <summary>Gets the existing value or atomically inserts a client-produced value when the key is missing or expired.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="valueFactory">Client-side factory evaluated before the get-or-insert request, even when the key already exists.</param>
    /// <param name="options">Entry options for a produced value. When <see langword="null" /> or without expiration fields, the entry does not expire by TTL.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The existing or added value result.</returns>
    /// <remarks>
    /// Overlapping callers sharing a client-side cache instance and key share in-flight factory work. Separate cache instances or
    /// processes can run factories independently. This is not distributed single-flight, and the factory can run for an existing key;
    /// do not use it for side effects that must happen exactly once.
    /// If the factory throws, the exception is propagated to all callers waiting on the same key.
    /// Each caller waits with its own <paramref name="cancellationToken" />: a canceled caller stops waiting and the others go on. The factory
    /// receives a token that is canceled only when every waiting caller has canceled.
    /// A caller that arrives after the request carrying the produced value was sent reuses that value and sends its own request, so the result
    /// it gets is never older than its call.
    /// </remarks>
    Task<CacheValueResult<T>> GetOrAddAsync(
        string key,
        Func<string, CancellationToken, Task<T?>> valueFactory,
        CacheEntryOptions? options = null,
        CancellationToken cancellationToken = default);

    /// <summary>Gets a value with presence information. Expired entries are returned as not found.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A value lookup result.</returns>
    Task<CacheValueResult<T>> GetValueAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>Removes a live entry.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true" /> when a live entry was removed; otherwise <see langword="false" />.</returns>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    Task<bool> RemoveAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>Removes expiration from a live entry.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true" /> when a live entry expiration was removed; otherwise <see langword="false" />.</returns>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    Task<bool> RemoveExpirationAsync(string key, CancellationToken cancellationToken = default);

    /// <summary>Atomically removes keys in one stable routing interval from a dynamic cluster.</summary>
    /// <param name="keys">One through 32 keys. Duplicate keys are counted once.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The number of existing keys removed by the operation.</returns>
    /// <remarks>A request spanning routing intervals or owners is rejected before any writes occur.</remarks>
    /// <exception cref="CommitOutcomeUnknownException">The deletion might have committed without a confirmed reply.</exception>
    /// <exception cref="NotSupportedException">This cache implementation does not support atomic multi-key removals.</exception>
    Task<int> RemoveManyAtomicAsync(IReadOnlyList<string> keys, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This cache does not support atomic multi-key removals.");

    /// <summary>Scans a page of keys in a dynamic cluster.</summary>
    /// <param name="pageSize">Maximum number of keys in the returned page, from 1 through 256.</param>
    /// <param name="cursor">The previous page's opaque continuation, or <see langword="null" /> to begin.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Keys and an optional continuation.</returns>
    /// <remarks>
    /// The scan uses a single committed routing revision and pauses while a range transfer is active.
    /// A stale continuation fails with <see cref="Transport.CacheTransportStatusCode.FailedPrecondition" />.
    /// Concurrent mutations can affect which keys are observed. A nonterminal page may be empty.
    /// </remarks>
    /// <exception cref="NotSupportedException">This cache implementation does not support dynamic cluster scans.</exception>
    Task<CacheScanPage> ScanAsync(int pageSize, string? cursor = null, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This cache does not support cluster scans.");

    /// <summary>Creates or overwrites the value for the key.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="value">Value to store.</param>
    /// <param name="options">
    /// Entry options. When <see langword="null" /> or without expiration fields, the entry does not expire by TTL, and any TTL
    /// the key had before is cleared.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the value has been stored.</returns>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    Task SetAsync(string key, T? value, CacheEntryOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>Sets independent keys and returns a separate outcome for each entry in input order.</summary>
    /// <param name="entries">The keys and values to write.</param>
    /// <param name="options">The expiration settings for each entry.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A result or error for every scheduled entry. An error does not roll back other writes.</returns>
    /// <remarks>All keys are validated before writing. Check each item for an ambiguous commit outcome before retrying it.</remarks>
    /// <exception cref="NotSupportedException">This cache implementation does not support batches.</exception>
    Task<IReadOnlyList<CacheBatchItemResult<bool>>> SetManyAsync(
        IReadOnlyList<KeyValuePair<string, T?>> entries,
        CacheEntryOptions? options = null,
        CancellationToken cancellationToken = default) => throw new NotSupportedException("This cache does not support batches.");

    /// <summary>Updates the expiration of a live entry using the provided relative expiration.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="expiration">Relative expiration to apply.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true" /> when a live entry was updated; otherwise <see langword="false" />.</returns>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    Task<bool> TouchAsync(string key, TimeSpan expiration, CancellationToken cancellationToken = default);

    /// <summary>Updates the expiration of a live entry using an absolute expiration time on the client clock.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="absoluteExpiration">
    /// Absolute point in time at which the entry expires, on the client clock; the client sends the time left before it, so the server clock
    /// does not need to agree. It must be in the future.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true" /> when a live entry was updated; otherwise <see langword="false" />.</returns>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    Task<bool> TouchAsync(string key, DateTimeOffset absoluteExpiration, CancellationToken cancellationToken = default);

    /// <summary>Attempts to add a new value for the key without throwing for an existing live entry.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="value">Value to store.</param>
    /// <param name="options">Entry options. When <see langword="null" /> or without expiration fields, the entry does not expire by TTL.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true" /> when the value was added; otherwise <see langword="false" />.</returns>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    Task<bool> TryAddAsync(string key, T? value, CacheEntryOptions? options = null, CancellationToken cancellationToken = default);

    /// <summary>Updates a live value in a dynamic cluster only if its entry version still matches.</summary>
    /// <param name="key">Cache key whose version was read.</param>
    /// <param name="value">New value to store. The existing expiration is preserved.</param>
    /// <param name="versionToken">The opaque version returned by <see cref="GetEntryAsync" /> for this key.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true" /> when the matching live entry was updated; otherwise <see langword="false" />.</returns>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    /// <exception cref="NotSupportedException">The cache implementation does not support versioned updates.</exception>
    Task<bool> TryUpdateAsync(string key, T? value, string versionToken, CancellationToken cancellationToken = default) =>
        throw new NotSupportedException("This cache does not support versioned updates.");

    /// <summary>Updates the value of a live entry without affecting its expiration.</summary>
    /// <param name="key">Cache key.</param>
    /// <param name="value">New value to store.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns><see langword="true" /> when a live entry was updated; otherwise <see langword="false" />.</returns>
    /// <remarks>
    /// The value update and expiration preservation are performed as a single cache operation.
    /// If the key is missing or expired, no value is written.
    /// </remarks>
    /// <exception cref="CommitOutcomeUnknownException">The operation may have taken effect, but its result could not be confirmed.</exception>
    Task<bool> UpdateAsync(string key, T? value, CancellationToken cancellationToken = default);
}
