using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.App.Decorators;

internal sealed partial class JournalLoggingCacheDecorator<T>
{
    /// <summary>Gets the adapter operations that share this cache's write serialization.</summary>
    internal DistributedAccessOperations DistributedAccess { get; }

    /// <summary>Executes adapter renewal using the cache owner's synchronization and storage.</summary>
    [Immutable]
    internal sealed class DistributedAccessOperations
    {
        private readonly JournalLoggingCacheDecorator<T> _owner;

        internal DistributedAccessOperations(JournalLoggingCacheDecorator<T> owner)
        {
            _owner = owner;
        }

        /// <summary>Reads and renews the same entry under the journal's key lock and apply slot.</summary>
        /// <param name="operationId">Client operation identifier.</param>
        /// <param name="cacheKey">Target cache key.</param>
        /// <param name="refresh">Whether to omit the payload from the result.</param>
        /// <param name="cancellationToken">Cancellation token before the journal append.</param>
        /// <param name="scope">Explicit request log correlation context.</param>
        /// <returns>The original payload when requested and present.</returns>
        internal async ValueTask<ReadOnlyMemory<byte>?> AccessDistributedAsync(
            string operationId,
            CacheKey cacheKey,
            bool refresh,
            CancellationToken cancellationToken,
            object? scope = null)
        {
            var upsert = new DecidedUpsert();
            var state = new DistributedAccessState(_owner, operationId, cacheKey, refresh, upsert);
            var result = await _owner._executor.ExecuteAsync(
                cacheKey,
                static (s, ct) => PrepareDistributedAccessAsync(s, ct),
                new DurableMutationPipeline<DistributedAccessState, ValueTuple<ReadOnlyMemory<byte>?>>(
                    state,
                    static (s, reservation) => reservation.PublishPut(s.CacheKey, s.Upsert.Payload),
                    static (s, ct) => ApplyDistributedAccessAsync(s, ct),
                    capacity: CapacityClaim.Create(_owner._capacityCache, false)),
                cancellationToken,
                false,
                scope).ConfigureAwait(false);
            return result.Item1;
        }

        private static async ValueTask<ValueTuple<ReadOnlyMemory<byte>?>> ApplyDistributedAccessAsync(DistributedAccessState state, CancellationToken cancellationToken)
        {
            var entry = state.Upsert.Entry ?? ThrowHelper.Throw<NodeCacheEntry<T>>(new InvalidOperationException("The distributed renewal was not prepared."));
            await state.Self._inner.SetEntryAsync(state.OperationId, state.CacheKey, entry, state.Upsert.Payload.Length, cancellationToken).ConfigureAwait(false);
            return ValueTuple.Create(state.Refresh ? default(ReadOnlyMemory<byte>?) : DistributedCacheAccess.ReadPayload(entry.Value, out _));
        }

        private static async ValueTask<DurableMutationCondition<ValueTuple<ReadOnlyMemory<byte>?>>> PrepareDistributedAccessAsync(
            DistributedAccessState state,
            CancellationToken cancellationToken)
        {
            var current = await state.Self.ReadCurrentAsync(state.CacheKey, cancellationToken).ConfigureAwait(false);
            var (payload, renewTo, _) = DistributedCacheAccess.Decide(current, state.Self.UtcNow);

            // The executor reserves a null skip result for a missing decision.
            var result = ValueTuple.Create(state.Refresh ? null : payload);
            if (renewTo is not { } deadline)
                return DurableMutationCondition<ValueTuple<ReadOnlyMemory<byte>?>>.Skip(result);

            var entry = new NodeCacheEntry<T>(current!.Value, current.Version, deadline, tags: current.Tags);
            var prepared = JournalEntryPayload.PrepareEncode(entry);
            state.Upsert.Set(entry, prepared);
            return DurableMutationCondition<ValueTuple<ReadOnlyMemory<byte>?>>.Apply(state.Self.ReplacementAdmission?.ClaimReplacement(state.CacheKey, current, entry) ?? default);
        }

        [Immutable]
        private readonly record struct DistributedAccessState(JournalLoggingCacheDecorator<T> Self, string OperationId, CacheKey CacheKey, bool Refresh, DecidedUpsert Upsert);
    }
}
