using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    private static class Recovery
    {
        internal static ReadOnlyMemory<byte> CaptureCore(RangeParticipant owner, ulong applied, bool forTransfer)
        {
            var current = Volatile.Read(ref owner._current);
            if (current == null || current.Image.Applied.Index != applied || Volatile.Read(ref owner._applying) || owner.IsRetired ||
                (forTransfer ? current.ForkReplay().BlocksTransfer(applied) : current.ForkReplay().Pins(applied)))
                return default;

            try
            {
                return current.Image.Pack();
            }
            catch (GroupSnapshotTooLargeException)
            {
                // Keep the WAL until a complete checkpoint fits. Malformed images still fail explicitly.
                return default;
            }
        }

        internal static async ValueTask<RangeServingPrefix?> RestoreAsync(RangeParticipant owner, IFollowerLog log, ulong appliedIndex, CancellationToken token)
        {
            owner.InvalidateForInstall();
            CheckActive(owner);
            owner._log = log;
            if (!Guid.TryParseExact(log.GroupId, "N", out var id) || id != owner._group)
                throw new InvalidDataException("A range participant cannot restore another group.");

            var baseline = await log.ReadRangeImageAsync(token).ConfigureAwait(false);
            if (baseline != null)
                RestoreBaseline(owner, baseline, appliedIndex);

            for (var index = baseline?.Applied.Index ?? 0; index < appliedIndex; index++)
            {
                var batch = await log.ReadEntriesAsync(index + 1, 1, token).ConfigureAwait(false);
                if (!batch.Retained || batch.CommitIndex < appliedIndex || batch.Entries.Count != 1 ||
                    batch.Entries[0].LogIndex != index + 1 || batch.Entries[0].Term < batch.PrevLogTerm)
                    throw new InvalidDataException("Missing committed range recovery prefix.");

                await ReplayAsync(owner, log, batch.Entries[0], token).ConfigureAwait(false);
            }

            CheckActive(owner);
            Volatile.Write(ref owner._applying, false);
            return owner._current;
        }

        internal static void AdvancePosition(RangeParticipant owner, HandoffLogPosition position, ReplicaVotingRecord? voting)
        {
            var image = owner._current?.Image;
            if (!position.IsValid() || position.Index != (image?.Applied.Index ?? 0) + 1 ||
                (image != null && !position.Follows(image.Applied)))
                throw new InvalidDataException("Range authority cannot skip a committed position.");

            if (image == null)
            {
                if (voting is not { IsJoint: false, Index: 1 })
                    throw new InvalidDataException("Range recovery needs a stable first configuration.");
                image = new RangeGroupImage(owner._cluster, owner._group, voting.Index, position, [], [], [], []);
            }

            image = image with { Applied = position, Configuration = voting?.Index ?? image.Configuration };
            image = RangeImageOwnership.WithInitial(image, owner._catalog());
            var replay = owner._current?.ForkReplay();
            if (voting != null)
                replay = replay?.Reconfigure(voting.Index);
            replay?.CompletePrefix(position);
            Volatile.Write(ref owner._current, new RangeServingPrefix(image, replay));
        }

        private static void CheckActive(RangeParticipant owner)
        {
            if (!owner.IsRetired)
                return;

            owner.InvalidateForInstall();
            throw new ReplicaUnseededException("The catalog permanently retired this range group.");
        }

        private static void RestoreBaseline(RangeParticipant owner, RangeGroupImage baseline, ulong appliedIndex)
        {
            if (baseline.Quota != RangeImageOwnership.QuotaFor(owner._catalog(), owner._group) || baseline.Cluster != owner._cluster || baseline.Group != owner._group || baseline.Applied.Index > appliedIndex)
                throw new InvalidDataException("The captured participant exceeds the durable cache boundary.");
            if (!RangeGrantEffects.MatchesCatalog(baseline, owner._catalog()))
                throw new ReplicaUnseededException("Waiting for the grant decisions in the recovered snapshot.");
            owner._current = new RangeServingPrefix(baseline);
            foreach (var frame in baseline.History)
            {
                if (RangeGeometryRecord.HasMarker(frame.Span))
                    RangeParticipant.Geometry.RequireGeometry(owner, RangeGeometryRecord.Decode(frame.Span));
                else
                    _ = Transfer.RequireProof(owner, RangeTransferRecord.Decode(frame.Span));
            }
        }

        private static async ValueTask ReplayAsync(RangeParticipant owner, IFollowerLog log, FollowerLogEntry entry, CancellationToken token)
        {
            var position = new HandoffLogPosition(entry.LogIndex, entry.Term);
            if (RangeMutationCodec.HasMarker(entry.PayloadSpan))
            {
                _ = await owner.ApplyMutationAsync(entry, null, null, token).ConfigureAwait(false);
            }
            else if (RangeGrantRecord.HasMarker(entry.PayloadSpan))
            {
                var item = RangeGrantRecord.Decode(entry.PayloadSpan);
                if (item.Position != position)
                    throw new InvalidDataException("Grant recovery position mismatch.");
                _ = owner.ApplyGrant(item, true);
            }
            else if (RangeRetryRecord.HasMarker(entry.PayloadSpan))
            {
                _ = RangeParticipant.Retry.ApplyRetryCollection(owner, RangeRetryRecord.Decode(entry.PayloadSpan), position, log.Idempotency, true);
            }
            else if (RangeGeometryRecord.HasMarker(entry.PayloadSpan))
            {
                var item = RangeGeometryRecord.Decode(entry.PayloadSpan);
                if (item.Position != position)
                    throw new InvalidDataException("Mismatched geometry replay position.");
                _ = RangeParticipant.Geometry.ApplyGeometry(owner, item, true);
            }
            else if (ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan))
            {
                var record = RangeTransferRecord.Decode(entry.PayloadSpan);
                if (record.Position != position)
                    throw new InvalidDataException("Range recovery position mismatch.");
                _ = await Transfer.ApplyCoreAsync(owner, record, true, 0, token).ConfigureAwait(false);
            }
            else
            {
                RestoreVoting(owner, in entry, position);
            }
        }

        private static void RestoreVoting(RangeParticipant owner, in FollowerLogEntry entry, HandoffLogPosition position)
        {
            ReplicaVotingRecord? voting = null;
            if (!ReplicaEntryPolicy.IsLeaderNoop(in entry) &&
                (!ReplicaVotingRecordCodec.TryDecode(entry.PayloadSpan, out voting) || voting.Index != position.Index || voting.Term != position.Term))
                throw new InvalidDataException("Unknown participant record during replay.");

            AdvancePosition(owner, position, voting);
        }
    }
}
