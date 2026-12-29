using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    private static class MutationReplay
    {
        internal static RangeGroupImage AppendReceipt(RangeGroupImage image, in ReplicaLogRecord record, in GroupIdempotencyRecord receipt)
        {
            // System expiration has a reserved operation scope, not a routable client identity.
            if (receipt.Kind == GroupRecordKind.UserMutation)
            {
                if (!RangeRejectionFloor.Allows(image.Floors, RangePartitioner.HashUtf8(record.KeyPayload.Span), record.OperationId))
                    throw new InvalidDataException("A committed mutation predates the retained range history.");

                foreach (var prior in image.Receipts)
                {
                    if (string.Equals(prior.OperationId, receipt.OperationId, StringComparison.Ordinal) && string.Equals(
                            prior.OperationScope,
                            receipt.OperationScope,
                            StringComparison.Ordinal))
                        throw new InvalidDataException("Duplicate committed range operation.");
                }

                image = image with { Receipts = [.. image.Receipts, receipt] };
            }

            return image;
        }

        internal static async Task ReplayMutationAsync(
            RangeParticipant owner,
            IRequestCache<StoredValue> cache,
            ReplicaLogRecord record,
            ReplicaEffectKind effect,
            (NodeCacheEntry<StoredValue>? Value, int? EncodedLength) stored,
            ulong through,
            CancellationToken token)
        {
            // Replay only retained keys. A later handoff may cover a subset of a batch.
            if (effect == ReplicaEffectKind.DeleteMany)
            {
                await RemoveManyAsync(cache, record, RetainedAsync, token).ConfigureAwait(false);
                return;
            }

            var victim = record.EvictedKey;
            if (victim != null && !await RetainedAsync(victim).ConfigureAwait(false))
                victim = null;
            if (await RetainedAsync(Encoding.UTF8.GetString(record.KeyPayload.Span)).ConfigureAwait(false))
                await ReplicaCacheApplier.ExecuteAsync(cache, record with { EvictedKey = victim }, effect, stored.Value, stored.EncodedLength, true, token).ConfigureAwait(false);
            else if (victim != null)
                _ = await ReplicaCacheApplier.RemoveReplicaAsync(cache, record.OperationId, new CacheKey(record.CacheName, victim), token).ConfigureAwait(false);
            return;

            async ValueTask<bool> RetainedAsync(string name)
            {
                var key = new CacheKey(record.CacheName, name);
                return !await WasTransferredAsync(owner, key, record.LogIndex, through, token).ConfigureAwait(false) && CheckOrigin(owner, key);
            }
        }

        internal static bool RequiresReplay(ulong through, ReplicaEffectKind effect) =>
            through != 0 && effect is ReplicaEffectKind.Upsert or ReplicaEffectKind.Delete or ReplicaEffectKind.DeleteMany;

        internal static Guid? Victim(RangeServingPrefix prefix, CatalogCheckpoint? catalog, in ReplicaLogRecord record) => record.EvictedKey is { } evicted
            ? RangeMutationAuthority.RouteFor(prefix, catalog, record.CacheName, evicted)?.Route.Id ?? Guid.Empty
            : null;

        internal static async ValueTask<bool> WasTransferredAsync(RangeParticipant owner, CacheKey key, ulong index, ulong through, CancellationToken token)
        {
            // An activation and a mutation must honor the same later handoff during recovery.
            if (owner._catalog() is { Ranges: { } ranges } catalog && catalog.ClusterId == owner._cluster)
            {
                foreach (var decision in ranges.Metadata.Decisions)
                {
                    if (!decision.Change.IsTransfer || decision.Aborted || decision.Published == 0 || decision.Change.Parents[0].Owner != owner._group ||
                        decision.Barrier is not { } freeze || freeze.Index <= index)
                        continue;

                    var id = RangeHandoffProof.Identity(owner._cluster, decision.Change);
                    if (!new RangeBatchFrontier.Bounds(id).Contains(AcorinRangePosition.For(new CacheKey(key.Namespace, key.Key))))
                        continue;

                    if (!MatchesTarget(owner, key, decision, id))
                        continue;

                    await VerifyBarrierAsync(owner, decision, id, freeze, through, token).ConfigureAwait(false);
                    return true;
                }
            }

            return false;
        }

        internal static (NodeCacheEntry<StoredValue>? Value, int? Length) WithOrigin(NodeCacheEntry<StoredValue>? value, int? encodedLength, Guid group, ulong index) =>
            value == null ? (null, encodedLength) : (value.WithReplicaOrigin(new ReplicaEntryOrigin(group, index)), null);

        private static bool CheckOrigin(RangeParticipant owner, CacheKey key) => owner._payload.CurrentOrigin(key) is { } origin && origin.Group != owner._group
            ? throw new ReplicaUnseededException("Range replay cannot replace another group's entry.")
            : true;

        private static bool MatchesTarget(RangeParticipant owner, CacheKey key, RangeDecision decision, RangeTransferIdentity id)
        {
            // A published target can already have acknowledged a deletion. There is no
            // physical origin for that key. The catalog activation and the exact committed
            // source fence still exclude the old effect, even before retirement.
            if (decision.Cleanup == null)
            {
                if (decision.Applied is not { } applied || !applied.IsValid())
                    throw new ReplicaUnseededException("Waiting for the published range activation.");

                if (owner._payload.CurrentOrigin(key) is { } target && (target.Group != id.Target || target.Index < applied.Index))
                    return false;
            }

            return true;
        }

        private static async Task RemoveManyAsync(IRequestCache<StoredValue> cache, ReplicaLogRecord record, Func<string, ValueTask<bool>> retainedAsync, CancellationToken token)
        {
            var keys = ReplicaAtomicRemove.ReadKeys(in record);
            var retained = new bool[keys.Length];
            for (var i = 0; i < keys.Length; i++)
                retained[i] = await retainedAsync(keys[i]).ConfigureAwait(false);

            for (var i = 0; i < keys.Length; i++)
            {
                if (retained[i])
                    _ = await ReplicaCacheApplier.RemoveReplicaAsync(cache, record.OperationId, new CacheKey(record.CacheName, keys[i]), token).ConfigureAwait(false);
            }
        }

        private static async ValueTask VerifyBarrierAsync(
            RangeParticipant owner,
            RangeDecision decision,
            RangeTransferIdentity id,
            HandoffLogPosition freeze,
            ulong through,
            CancellationToken token)
        {
            var required = decision.Cleanup ?? freeze;
            var step = decision.Cleanup == null ? RangeTransferStep.Freeze : RangeTransferStep.Retire;
            if (required.Index > through || owner._log == null)
                throw new ReplicaUnseededException("Range replay needs the committed source barrier.");

            var entries = await owner._log.GetCommittedEntriesAsync(required.Index - 1, 1, token).ConfigureAwait(false);
            if (entries.Count != 1 || entries[0].LogIndex != required.Index || entries[0].Term != required.Term)
                throw new ReplicaUnseededException("Source barrier is missing from the committed prefix.");

            var proof = RangeTransferRecord.Decode(entries[0].PayloadSpan);
            if (proof.Step != step || proof.Position != required || proof.Identity != id || !RangeHandoffProof.Matches(decision, proof, false))
                throw new InvalidDataException("Source barrier contradicts the published range.");
        }
    }
}
