using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    private static class Transfer
    {
        internal static async ValueTask<RangeServingPrefix> ApplyCoreAsync(
            RangeParticipant owner,
            RangeTransferRecord record,
            bool restoring,
            ulong replayThrough,
            CancellationToken token)
        {
            var started = owner.Telemetry == null || restoring ? 0 : Stopwatch.GetTimestamp();
            var current = owner._current ?? ThrowHelper.Throw<RangeServingPrefix>(new ReplicaUnseededException("The participant has not recovered its voting prefix."));
            var proof = RequireProof(owner, record);
            var configuration = owner._group == record.Identity.Target ? record.Identity.TargetConfiguration : record.Identity.SourceConfiguration;
            if (current.Image.Configuration != configuration || record.Position.Index != current.Image.Applied.Index + 1)
                throw new InvalidDataException("Transfer is outside the applied configuration.");

            var replay = current.ForkReplay();
            var frame = record.Encode();
            replay.Append(frame, record.Position);
            var image = RecordStep(owner, current, record, replay, frame);

            if (record.Step == RangeTransferStep.Activate)
            {
                image = await ImportAsync(owner, record, (restoring, replayThrough), image, replay, IsCurrent, token).ConfigureAwait(false);
            }
            else if (record.Step == RangeTransferStep.Retire)
            {
                image = Retire(owner, image, record, replay, proof.Change);
                if (!restoring)
                    await owner._payload.RetireAsync(record, IsCurrent, token).ConfigureAwait(false);
            }
            else if (record is { Step: RangeTransferStep.Publish, Identity.Through: null })
            {
                image = RangeImageOwnership.Add(image, proof.Change.Destination);
            }

            if (!restoring)
                owner.Telemetry?.Transfer(owner._group, record.Identity.Parent.Id, frame.Length, Stopwatch.GetElapsedTime(started).Ticks);

            var next = current.AfterTransfer(image, replay);
            Volatile.Write(ref owner._current, next);
            if (!restoring && record.Step == RangeTransferStep.Activate && owner.BeforeApplied is { } installed)
                await installed(token).ConfigureAwait(false);
            return next;

            bool IsCurrent(RangeTransferRecord candidate)
            {
                return ReferenceEquals(current, owner._current) && RangeHandoffProof.Find(owner._catalog(), candidate.Identity) is { } item &&
                       RangeHandoffProof.Matches(item, candidate, false);
            }
        }

        internal static RangeDecision RequireProof(RangeParticipant owner, RangeTransferRecord record)
        {
            if (record.Group != owner._group || record.Identity.Cluster != owner._cluster)
                throw new InvalidDataException("Participant belongs to another group.");
            var catalog = owner._catalog();
            var proof = RangeHandoffProof.Find(catalog, record.Identity);
            var missing = proof == null || record.Decision?.Index > proof.Decision || record.Publication?.Index > proof.Published;
            return missing
                ? throw new ReplicaUnseededException(
                    $"Waiting for committed transfer evidence. attempt={record.Identity.Attempt:N} step={record.Step} index={record.Position.Index} catalog={catalog?.Revision} " +
                    $"reservation={proof?.Reservation} decision={proof?.Decision} requiredDecision={record.Decision?.Index} published={proof?.Published} requiredPublication={record.Publication?.Index}")
                : ConfirmProof(proof!, record);
        }

        private static RangeDecision ConfirmProof(RangeDecision proof, RangeTransferRecord record) => RangeHandoffProof.Matches(proof, record, false)
            ? proof
            : throw new InvalidDataException("Range record contradicts its committed decision.");

        private static async ValueTask<RangeGroupImage> ImportAsync(
            RangeParticipant owner,
            RangeTransferRecord record,
            (bool Restoring, ulong ReplayThrough) mode,
            RangeGroupImage image,
            RangeTransferReplay replay,
            Func<RangeTransferRecord, bool> isCurrent,
            CancellationToken token)
        {
            var (restoring, replayThrough) = mode;
            if (!restoring)
                await owner._persistSource(record, token).ConfigureAwait(false);
            var stream = await RangeParticipantStage.OpenAsync(owner._log!, record, token).ConfigureAwait(false);
            await using var lifetime = stream.ConfigureAwait(false);
            var manifest = new RangeTransferManifest(record.Identity, record.Freeze, stream.Length, record.Sequence, record.Digest);
            var result = await RangeTransferPayload.ReadMetadataAsync(manifest, record, stream, token).ConfigureAwait(false);
            if (!restoring && owner.BeforeImport is { } before)
                await before(token).ConfigureAwait(false);
            image = RangePayloadEffects.Import(image, record, result, replay);
            if (!restoring && owner.AfterImport is { } after)
                await after(token).ConfigureAwait(false);
            if (!restoring)
            {
                Func<CacheKey, ulong, ulong, CancellationToken, ValueTask<bool>>? transferred = replayThrough == 0 ? null : CheckReplayAsync;
                _ = await owner._payload.ActivateAsync(
                    manifest,
                    record,
                    stream,
                    isCurrent,
                    token,
                    replayThrough == 0 ? null : (owner._log!, replayThrough),
                    (owner.ItemApplied, transferred)).ConfigureAwait(false);
            }

            return image;

            async ValueTask<bool> CheckReplayAsync(CacheKey key, ulong index, ulong through, CancellationToken cancellation)
            {
                if (await MutationReplay.WasTransferredAsync(owner, key, index, through, cancellation).ConfigureAwait(false))
                    return true;

                await RangeActivationRecovery.RequireReplayBoundaryAsync(owner._payload, key, record, owner._log!, through, cancellation).ConfigureAwait(false);
                return false;
            }
        }

        private static RangeGroupImage RecordStep(RangeParticipant owner, RangeServingPrefix current, RangeTransferRecord record, RangeTransferReplay replay, byte[] frame)
        {
            if (record is { Step: RangeTransferStep.Chunk, Sequence: 0 })
            {
                // Until activation the retained WAL is the durable reservation, including after election.
                if (!current.TryReserve(record.Chunk.Span, out var reservation))
                    throw new InvalidDataException("A committed stage exceeds the retained receipt budget.");
                replay.ReserveReceipts(record.Identity.Attempt, reservation);
            }

            var image = RangeImageOwnership.WithInitial(current.Image, owner._catalog()) with { Applied = record.Position };
            if (record.Step == RangeTransferStep.Freeze && !image.Owned.AsSpan().Contains(record.Identity.Parent))
                throw new InvalidDataException("Source does not hold the frozen generation.");

            if (record.Step is RangeTransferStep.Freeze or RangeTransferStep.ReleaseFence or RangeTransferStep.Retire)
                image = RangeOccupiedCharges.Source(image, record);

            if (record.Step is RangeTransferStep.ReleaseFence or RangeTransferStep.Retire)
                Interlocked.Exchange(ref owner._speculative, null)?.Lease.Dispose();

            if (record.Step != RangeTransferStep.Chunk)
                image = image with { History = [.. image.History, frame] };

            if (record.Step is RangeTransferStep.Publish or RangeTransferStep.Abort && record.Sequence > 0)
                image = image.Summarize(record.Identity.Attempt);

            return image;
        }

        private static RangeGroupImage Retire(RangeParticipant owner, RangeGroupImage image, RangeTransferRecord record, RangeTransferReplay replay, RangeChange change)
        {
            image = RangePayloadEffects.Retire(image, record, replay, owner._log?.Idempotency);
            if (record.Identity.Through != null)
                return image;

            image = RangeImageOwnership.Remove(image, record.Identity.Parent);
            if (!change.IsSplitTransfer)
                return image;

            image = RangeImageOwnership.SplitFloors(image, record.Identity.Start);
            return RangeImageOwnership.Add(image, change.Successors[0]);
        }
    }
}
