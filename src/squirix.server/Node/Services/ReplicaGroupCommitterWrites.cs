using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;

namespace Squirix.Server.Node.Services;

/// <summary>The typed replicated writes of <see cref="ReplicaGroupCommitter" />: each prepares its own mutation and decodes its own outcome.</summary>
internal static class ReplicaGroupCommitterWrites
{
    extension(ReplicaGroupCommitter committer)
    {
        /// <summary>Commits or replays a serialized adapter access through the existing group mutation pipeline.</summary>
        /// <param name="operationId">Client identity retained across attempts of this access.</param>
        /// <param name="cacheName">Target cache name.</param>
        /// <param name="key">Target key.</param>
        /// <param name="refresh">Whether the response omits the value.</param>
        /// <param name="cancellationToken">Cancellation token for queueing.</param>
        /// <param name="scope">Explicit request log correlation context.</param>
        /// <param name="direct">Native routing proof retained until execution.</param>
        /// <returns>The transient payload captured by this Get execution, if any.</returns>
        internal async Task<ReadOnlyMemory<byte>?> CommitDistributedAccessAsync(
            string operationId,
            string cacheName,
            string key,
            bool refresh,
            CancellationToken cancellationToken,
            object? scope = null,
            ClusterDirectHint? direct = null)
        {
            var request = new ReplicaDistributedAccessRequest(operationId, cacheName, key, refresh);
            try
            {
                _ = await committer.CommitAsync(request, ReplicaOutcomeCodec.DecodeApplied, cancellationToken, scope, direct).ConfigureAwait(false);
                return request.Payload;
            }
            finally
            {
                request.ReleasePayload();
            }
        }

        /// <summary>Commits a replicated remove and returns whether the key was removed.</summary>
        /// <param name="operationId">Client operation identifier.</param>
        /// <param name="cacheName">Target cache name.</param>
        /// <param name="key">Target key.</param>
        /// <param name="cancellationToken">Cancellation token for queueing only; the commit itself is budget-bounded.</param>
        /// <param name="scope">Explicit request log correlation context.</param>
        /// <param name="direct">Native routing proof retained until execution.</param>
        /// <returns>Whether the live entry was removed.</returns>
        internal Task<bool>
            CommitRemoveAsync(string operationId, string cacheName, string key, CancellationToken cancellationToken, object? scope = null, ClusterDirectHint? direct = null) =>
            committer.CommitAsync(
                new ReplicaStateCommitRequest<(string OperationId, string CacheName, string Key)>(
                    (cacheName, operationId, key),
                    (operationId, cacheName, key),
                    static write => ReplicaOperationFingerprints.Remove(write.OperationId, write.CacheName, write.Key),
                    static (factory, write, index, token) => factory.PrepareRemoveAsync(write.OperationId, write.CacheName, write.Key, index, token)),
                ReplicaOutcomeCodec.DecodeApplied,
                cancellationToken,
                scope,
                direct);

        /// <summary>Commits a replicated expiration removal.</summary>
        /// <param name="operationId">Client operation identifier.</param>
        /// <param name="cacheName">Target cache name.</param>
        /// <param name="key">Target key.</param>
        /// <param name="cancellationToken">Cancellation token for queueing only; the commit itself is budget-bounded.</param>
        /// <param name="scope">Explicit request log correlation context.</param>
        /// <param name="direct">Native routing proof retained until execution.</param>
        /// <returns><see langword="true" /> when an expiration was present and cleared.</returns>
        internal Task<bool>
            CommitRemoveExpirationAsync(
                string operationId,
                string cacheName,
                string key,
                CancellationToken cancellationToken,
                object? scope = null,
                ClusterDirectHint? direct = null) => committer.CommitAsync(
            new ReplicaStateCommitRequest<(string OperationId, string CacheName, string Key)>(
                (cacheName, operationId, key),
                (operationId, cacheName, key),
                static write => ReplicaOperationFingerprints.RemoveExpiration(write.OperationId, write.CacheName, write.Key),
                static (factory, write, index, token) => factory.PrepareRemoveExpirationAsync(write.OperationId, write.CacheName, write.Key, index, token)),
            ReplicaOutcomeCodec.DecodeApplied,
            cancellationToken,
            scope,
            direct);

        internal Task<bool> CommitReplaceEntryAsync(
            string operationId,
            string cacheName,
            string key,
            NodeCacheEntry<StoredValue> entry,
            CancellationToken cancellationToken,
            object? scope = null,
            ClusterDirectHint? direct = null) => committer.CommitAsync(
            new ReplicaStateCommitRequest<(string OperationId, string CacheName, string Key, NodeCacheEntry<StoredValue> Entry)>(
                (cacheName, operationId, key),
                (operationId, cacheName, key, entry),
                static write => ReplicaOperationFingerprints.ReplaceEntry(write.OperationId, write.CacheName, write.Key, write.Entry),
                static (factory, write, index, token) => factory.PrepareReplaceEntryAsync(write.OperationId, write.CacheName, write.Key, write.Entry, index, token))
            {
                CommitAlone = committer.ReplacementAdmission != null,
                ReplayBeforePrepare = true,
            },
            ReplicaOutcomeCodec.DecodeApplied,
            cancellationToken,
            scope,
            direct);

        /// <summary>Commits a replicated unconditional writing.</summary>
        /// <param name="operationId">Client operation identifier.</param>
        /// <param name="cacheName">Target cache name.</param>
        /// <param name="key">Target key.</param>
        /// <param name="entry">Entry to write.</param>
        /// <param name="cancellationToken">Cancellation token for queueing only; the commit itself is budget-bounded.</param>
        /// <param name="scope">Explicit request log correlation context.</param>
        /// <param name="direct">Native routing proof retained until execution.</param>
        /// <returns>A task that completes after the commit.</returns>
        internal Task CommitSetAsync(
            string operationId,
            string cacheName,
            string key,
            NodeCacheEntry<StoredValue> entry,
            CancellationToken cancellationToken,
            object? scope = null,
            ClusterDirectHint? direct = null) => committer.CommitAsync(
            new ReplicaStateCommitRequest<(string OperationId, string CacheName, string Key, NodeCacheEntry<StoredValue> Entry)>(
                (cacheName, operationId, key),
                (operationId, cacheName, key, entry),
                static write => ReplicaOperationFingerprints.Set(write.OperationId, write.CacheName, write.Key, write.Entry),
                static (factory, write, index, _) => new ValueTask<PreparedReplicaMutation>(factory.PrepareSet(write.OperationId, write.CacheName, write.Key, write.Entry, index)))
            {
                ReportWindowRefusal = true,
            },
            static _ => true,
            cancellationToken,
            scope,
            direct);

        /// <summary>Commits a replicated conditional expiration refresh.</summary>
        /// <param name="operationId">Client operation identifier.</param>
        /// <param name="cacheName">Target cache name.</param>
        /// <param name="key">Target key.</param>
        /// <param name="expiration">New expiration.</param>
        /// <param name="cancellationToken">Cancellation token for queueing only; the commit itself is budget-bounded.</param>
        /// <param name="scope">Explicit request log correlation context.</param>
        /// <param name="direct">Native routing proof retained until execution.</param>
        /// <returns><see langword="true" /> when the key exists and the expiration was refreshed.</returns>
        internal Task<bool>
            CommitTouchAsync(
                string operationId,
                string cacheName,
                string key,
                TimeSpan expiration,
                CancellationToken cancellationToken,
                object? scope = null,
                ClusterDirectHint? direct = null) => committer.CommitAsync(
            new ReplicaStateCommitRequest<(string OperationId, string CacheName, string Key, TimeSpan Expiration)>(
                (cacheName, operationId, key),
                (operationId, cacheName, key, expiration),
                static write => ReplicaOperationFingerprints.Touch(write.OperationId, write.CacheName, write.Key, write.Expiration),
                static (factory, write, index, token) => factory.PrepareTouchAsync(write.OperationId, write.CacheName, write.Key, write.Expiration, index, token)),
            ReplicaOutcomeCodec.DecodeApplied,
            cancellationToken,
            scope,
            direct);

        /// <summary>Commits a replicated conditional adding and returns whether the key was absent.</summary>
        /// <param name="operationId">Client operation identifier.</param>
        /// <param name="cacheName">Target cache name.</param>
        /// <param name="key">Target key.</param>
        /// <param name="entry">Entry to add when absent.</param>
        /// <param name="cancellationToken">Cancellation token for queueing only; the commit itself is budget-bounded.</param>
        /// <param name="scope">Explicit request log correlation context.</param>
        /// <param name="direct">Native routing proof retained until execution.</param>
        /// <returns><see langword="true" /> when the key was absent and the entry was added.</returns>
        internal Task<bool>
            CommitTryAddAsync(
                string operationId,
                string cacheName,
                string key,
                NodeCacheEntry<StoredValue> entry,
                CancellationToken cancellationToken,
                object? scope = null,
                ClusterDirectHint? direct = null) => committer.CommitAsync(
            new ReplicaStateCommitRequest<(string OperationId, string CacheName, string Key, NodeCacheEntry<StoredValue> Entry)>(
                (cacheName, operationId, key),
                (operationId, cacheName, key, entry),
                static write => ReplicaOperationFingerprints.AddIfAbsent(write.OperationId, write.CacheName, write.Key, write.Entry),
                static (factory, write, index, token) => factory.PrepareTryAddAsync(write.OperationId, write.CacheName, write.Key, write.Entry, index, token)),
            ReplicaOutcomeCodec.DecodeApplied,
            cancellationToken,
            scope,
            direct);

        /// <summary>Commits a replicated value replacement.</summary>
        /// <param name="operationId">Client operation identifier.</param>
        /// <param name="cacheName">Target cache name.</param>
        /// <param name="key">Target key.</param>
        /// <param name="value">Replacement value.</param>
        /// <param name="cancellationToken">Cancellation token for queueing only; the commit itself is budget-bounded.</param>
        /// <param name="scope">Explicit request log correlation context.</param>
        /// <param name="direct">Native routing proof retained until execution.</param>
        /// <returns><see langword="true" /> when the key exists and the value was replaced.</returns>
        internal Task<bool>
            CommitUpdateAsync(
                string operationId,
                string cacheName,
                string key,
                in StoredValue value,
                CancellationToken cancellationToken,
                object? scope = null,
                ClusterDirectHint? direct = null) => committer.CommitAsync(
            new ReplicaStateCommitRequest<(string OperationId, string CacheName, string Key, StoredValue Value)>(
                (cacheName, operationId, key),
                (operationId, cacheName, key, value),
                static write => ReplicaOperationFingerprints.Update(write.OperationId, write.CacheName, write.Key, in write.Value),
                static (factory, write, index, token) => factory.PrepareUpdateAsync(write.OperationId, write.CacheName, write.Key, write.Value, index, token)),
            ReplicaOutcomeCodec.DecodeApplied,
            cancellationToken,
            scope,
            direct);

        /// <summary>Expires a key whose stored entry may be past its deadline, sharing one run with the concurrent expiries of the key.</summary>
        /// <param name="cacheName">Target cache name.</param>
        /// <param name="key">Target key.</param>
        /// <param name="cancellationToken">Ends this caller's wait only; the shared expiry goes on.</param>
        /// <returns>
        /// <see langword="null" /> once the tombstone of the expired entry is committed and applied, or when the key is absent; the stored
        /// entry when the leader finds it live.
        /// </returns>
        /// <exception cref="ObjectDisposedException">The committer is disposing or disposed.</exception>
        /// <remarks>Any other failure leaves the expiry undecided: the key may not be reported absent until a later expiry commits.</remarks>
        internal Task<NodeCacheEntry<StoredValue>?> ExpireAsync(string cacheName, string key, CancellationToken cancellationToken) =>
            committer.Expiration.ExpireAsync(cacheName, key, cancellationToken);

        /// <summary>Expires several keys together on the leader: the keys go to the expiry queue at once and are committed in batches.</summary>
        /// <param name="keys">Target caches and keys.</param>
        /// <param name="cancellationToken">Ends this caller's waits only; the shared expiries go on.</param>
        /// <returns>One task per key, in order, each as the task of <see cref="ExpireAsync" />.</returns>
        /// <exception cref="ObjectDisposedException">The committer is disposing or disposed.</exception>
        internal Task<NodeCacheEntry<StoredValue>?>[] ExpireMany(IReadOnlyList<(string CacheName, string Key)> keys, CancellationToken cancellationToken) =>
            committer.Expiration.ExpireMany(keys, cancellationToken);
    }
}
