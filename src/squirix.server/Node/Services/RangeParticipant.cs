using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>One data group's applied participant state. Writers hold the group driver lease.</summary>
internal sealed partial class RangeParticipant : IRangeParticipant
{
    private readonly Guid _cluster;
    private readonly Guid _group;
    private readonly Func<CatalogCheckpoint?> _catalog;
    private readonly RangeTransferPayload _payload;
    private readonly Func<RangeTransferRecord, CancellationToken, Task> _persistSource;
    private IFollowerLog? _log;
    private Prepared? _speculative;
    private RangeServingPrefix? _current;
    private bool _applying;

    internal RangeParticipant(Guid cluster, Guid group, Func<CatalogCheckpoint?> catalog,
        RangeTransferPayload payload, Func<RangeTransferRecord, CancellationToken, Task> persistSource)
    {
        _cluster = cluster;
        _group = group;
        _catalog = catalog;
        _payload = payload;
        _persistSource = persistSource;
    }

    internal bool IsRetired => _catalog() is { } state && RangeGroupLifecycle.IsRetired(state, _group);

    internal bool MapPublished => _catalog() is { Ranges.Revision: > 0 } state &&
        state.ClusterId == _cluster && !RangeGroupLifecycle.IsRetired(state, _group);

    internal Func<CancellationToken, ValueTask>? BeforeImport { get; set; }

    internal Func<CancellationToken, ValueTask>? AfterImport { get; set; }

    internal Func<CancellationToken, ValueTask>? BeforeApplied { get; set; }

    internal Func<CancellationToken, ValueTask>? ItemApplied { get; set; }

    internal RangeTelemetry? Telemetry { get; init; }

    internal RangeHostWork Work { get; init; } = new();

    public bool Authorizes(RangeTransferRecord record)
    {
        var catalog = _catalog();
        if (record.Group != _group || record.Identity.Cluster != _cluster || catalog == null || RangeGroupLifecycle.IsRetired(catalog, _group) ||
            RangeHandoffProof.Find(catalog, record.Identity) is not { } item || !RangeHandoffProof.Matches(item, record, true))
            return false;

        if (record.Step == RangeTransferStep.Chunk && catalog?.Ranges?.Metadata.Budget is { } budget)
        {
            long end = ((long)record.Sequence * HandoffFields.ImageChunkBytes) + record.Chunk.Length;
            return record.Sequence >= 0 && end <= budget.TransferBytes(catalog, record.Identity.Parent.Owner, record.Identity.Target);
        }

        if (record.Step != RangeTransferStep.Freeze)
            return true;

        var current = Volatile.Read(ref _current);
        return catalog?.Ranges is { Revision: > 0 } ranges && ranges.Routes.AsSpan().Contains(record.Identity.Parent) &&
            current != null && !Volatile.Read(ref _applying) && current.ForkReplay().Latest(record.Identity.Attempt) == null &&
            current.Image.Configuration == record.Identity.SourceConfiguration &&
            WithInitial(current.Image, catalog).Owned.AsSpan().Contains(record.Identity.Parent);
    }

    internal async Task PrepareAsync(RangeTransferIdentity id, CancellationToken token)
    {
        var prefix = Volatile.Read(ref _current);
        if (prefix == null || IsRetired || Volatile.Read(ref _applying) || prefix.Image.Configuration != id.SourceConfiguration ||
            prefix.Image.Group != id.Parent.Owner || !prefix.Image.Owned.AsSpan().Contains(id.Parent))
            return;

        var reservation = Work.Pressured ? null : Work.Precopy.TryEnter();
        if (reservation == null)
            return;

        try
        {
            var copy = await _payload.PrepareAsync(id, prefix.Image.Applied, token).ConfigureAwait(false);
            if (copy == null || !SameControl(prefix))
                return;

            var prepared = new Prepared(copy, reservation);
            Interlocked.Exchange(ref _speculative, prepared)?.Lease.Dispose();
            reservation = null;
            if (!SameControl(prefix) && ReferenceEquals(Interlocked.CompareExchange(ref _speculative, null, prepared), prepared))
                prepared.Lease.Dispose();
        }
        finally
        {
            reservation?.Dispose();
        }
    }

    private bool SameControl(RangeServingPrefix prefix) =>
        !Volatile.Read(ref _applying) && ReferenceEquals(prefix.ControlPrefix, Volatile.Read(ref _current)?.ControlPrefix) &&
        !Volatile.Read(ref _applying);

    internal void InvalidateForInstall()
    {
        Volatile.Write(ref _applying, true);
        Volatile.Write(ref _current, null);
        Interlocked.Exchange(ref _speculative, null)?.Lease.Dispose();
    }

    internal async Task<Stream> ExportAsync(RangeTransferRecord freeze, CancellationToken token)
    {
        var log = _log ?? throw ServerOpContract.SlotTransferInProgress();
        // Pin the durable control image, not a later unrelated write that may still await a flush.
        var prefix = Volatile.Read(ref _current)?.ControlPrefix ?? throw ServerOpContract.SlotTransferInProgress();
        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        var pin = new RangeBatchPin(prefix.Image, status, prefix.Image.Applied, true, false)
        {
            Replay = prefix.ForkReplay(),
        };
        if (Current() == null || !pin.Covers(freeze, allowFloors: true))
            throw ServerOpContract.SlotTransferInProgress();

        try
        {
            using var export = Work.Export.TryEnter(Work.Pressured) ?? throw ServerOpContract.SlotTransferInProgress();
            var candidate = Interlocked.Exchange(ref _speculative, null);
            using var reservation = candidate?.Lease;
            var copy = candidate == null ? null :
                await candidate.Copy.VerifyAsync(log, freeze, prefix.Image.Applied.Index, token).ConfigureAwait(false);
            var state = _catalog();
            var limit = state?.Ranges?.Metadata.Budget?.TransferBytes(state, freeze.Group, freeze.Identity.Target) ?? long.MaxValue;
            return await RangeHandoffDriver.ExportLocalAsync(
                _payload, freeze, Current, RangeParticipantStage.CreateSpill, token, copy, limit).ConfigureAwait(false);
        }
        catch (InvalidDataException) when (Current() == null)
        {
            throw ServerOpContract.SlotTransferInProgress();
        }

        RangeBatchPin? Current() =>
            SameControl(prefix) && ReferenceEquals(log, _log) ? pin : null;
    }

    internal RangeInstall? ValidateInstall(in GroupSnapshot snapshot)
    {
        if (snapshot.RangeImage.IsEmpty || snapshot.GroupId != _group.ToString("N") ||
            snapshot.VotingConfiguration is not { IsJoint: false } voting)
            return null;

        var image = RangeGroupImage.ReadBaseline(snapshot.RangeImage);
        if (image.Quota != QuotaFor(_catalog(), _group) || image.Group != _group || image.Cluster != _cluster || image.Configuration != voting.Index ||
            image.Applied != new HandoffLogPosition(snapshot.LastIncludedIndex, snapshot.LastIncludedTerm))
            return null;

        var install = new RangeInstall(image, _catalog, _payload);
        return install.IsCurrent() ? install : null;
    }

    public ReadOnlyMemory<byte> Capture(ulong applied) => CaptureCore(applied, false);

    public ReadOnlyMemory<byte> CaptureForTransfer(ulong applied) => CaptureCore(applied, true);

    private ReadOnlyMemory<byte> CaptureCore(ulong applied, bool forTransfer)
    {
        var current = Volatile.Read(ref _current);
        if (current == null || current.Image.Applied.Index != applied || Volatile.Read(ref _applying) || IsRetired ||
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

    public async ValueTask<RangeServingPrefix?> RestoreAsync(IFollowerLog log, ulong appliedIndex, CancellationToken token)
    {
        InvalidateForInstall();
        RequireActiveGroup();
        _log = log;
        if (!Guid.TryParseExact(log.GroupId, "N", out var id) || id != _group)
            throw new InvalidDataException("A range participant cannot restore another group.");

        var baseline = await log.ReadRangeImageAsync(token).ConfigureAwait(false);
        if (baseline != null)
        {
            if (baseline.Quota != QuotaFor(_catalog(), _group) || baseline.Cluster != _cluster || baseline.Group != _group || baseline.Applied.Index > appliedIndex)
                throw new InvalidDataException("The captured participant exceeds the durable cache boundary.");
            if (!RangeGrantEffects.MatchesCatalog(baseline, _catalog()))
                throw new ReplicaUnseededException("Waiting for the grant decisions in the recovered snapshot.");
            _current = new RangeServingPrefix(baseline);
            foreach (var frame in baseline.History)
            {
                if (RangeGeometryRecord.HasMarker(frame.Span))
                    RequireGeometry(RangeGeometryRecord.Decode(frame.Span));
                else
                    _ = RequireProof(RangeTransferRecord.Decode(frame.Span));
            }
        }

        ulong index = baseline?.Applied.Index ?? 0;
        while (index < appliedIndex)
        {
            var batch = await log.ReadEntriesAsync(index + 1, 1, token).ConfigureAwait(false);
            if (!batch.Retained || batch.CommitIndex < appliedIndex || batch.Entries.Count != 1 ||
                batch.Entries[0].LogIndex != index + 1 || batch.Entries[0].Term < batch.PrevLogTerm)
                throw new InvalidDataException("Missing committed range recovery prefix.");

            var entry = batch.Entries[0];
            var position = new HandoffLogPosition(entry.LogIndex, entry.Term);
            if (RangeMutationCodec.HasMarker(entry.PayloadSpan))
            {
                _ = await ApplyMutationAsync(entry, null, null, token).ConfigureAwait(false);
            }
            else if (RangeGrantRecord.HasMarker(entry.PayloadSpan))
            {
                var item = RangeGrantRecord.Decode(entry.PayloadSpan);
                if (item.Position != position)
                    throw new InvalidDataException("Grant recovery position mismatch.");
                _ = ApplyGrant(item, recovering: true);
            }
            else if (RangeRetryRecord.HasMarker(entry.PayloadSpan))
            {
                _ = ApplyRetryCollection(RangeRetryRecord.Decode(entry.PayloadSpan), position, log.Idempotency, recovering: true);
            }
            else if (RangeGeometryRecord.HasMarker(entry.PayloadSpan))
            {
                var item = RangeGeometryRecord.Decode(entry.PayloadSpan);
                if (item.Position != position)
                    throw new InvalidDataException("Mismatched geometry replay position.");
                _ = ApplyGeometry(item, recovering: true);
            }
            else if (ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan))
            {
                var record = RangeTransferRecord.Decode(entry.PayloadSpan);
                if (record.Position != position)
                    throw new InvalidDataException("Range recovery position mismatch.");
                _ = await ApplyCoreAsync(record, true, 0, token).ConfigureAwait(false);
            }
            else
            {
                ReplicaVotingRecord? voting = null;
                if (!ReplicaEntryPolicy.IsLeaderNoop(in entry) &&
                    (!ReplicaVotingRecordCodec.TryDecode(entry.PayloadSpan, out voting) || voting.Index != position.Index || voting.Term != position.Term))
                    throw new InvalidDataException("Unknown participant record during replay.");

                Advance(position, voting);
            }

            index++;
        }

        RequireActiveGroup();
        Volatile.Write(ref _applying, false);
        return _current;
    }

    // Reconcile a recovered cache journal with the durable Raft prefix. RetireAsync removes
    // only rows still tagged with this group at or before the corresponding freeze.
    internal async Task ReclaimRecoveredAsync(RangeServingPrefix prefix, CancellationToken token)
    {
        foreach (var record in prefix.ForkReplay().Participants)
        {
            if (record.Step == RangeTransferStep.Retire)
                await _payload.RetireAsync(record, IsCurrent, token).ConfigureAwait(false);
        }

        bool IsCurrent(RangeTransferRecord candidate) =>
            ReferenceEquals(prefix, _current) && RangeHandoffProof.Find(_catalog(), candidate.Identity) is { } item &&
            RangeHandoffProof.Matches(item, candidate, false);
    }

    private void RequireActiveGroup()
    {
        if (!IsRetired)
            return;

        InvalidateForInstall();
        throw new ReplicaUnseededException("The catalog permanently retired this range group.");
    }

    public ValueTask<RangeServingPrefix?> AdvanceAsync(HandoffLogPosition applied, ReplicaVotingRecord? voting, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        Volatile.Write(ref _applying, true);
        Advance(applied, voting);
        Volatile.Write(ref _applying, false);
        return ValueTask.FromResult(_current);
    }

    public async ValueTask<RangeServingPrefix> ApplyAsync(RangeTransferRecord record, CancellationToken token, ulong replayThrough = 0)
    {
        Volatile.Write(ref _applying, true);
        var next = await ApplyCoreAsync(record, false, replayThrough, token).ConfigureAwait(false);
        Volatile.Write(ref _applying, false);
        return next;
    }

    internal CacheKey? SelectVictim(CacheKey key, Func<CacheKey, string, (bool Exists, CacheKey? Victim)>? inspect)
    {
        var prefix = Volatile.Read(ref _current);
        if (prefix == null || Volatile.Read(ref _applying))
            throw ServerOpContract.SlotTransferInProgress();

        return RangeCharges.Select(prefix.Image, key, inspect);
    }

    internal byte[] PrepareMutation(ReplicaLogRecord record)
    {
        var prefix = Volatile.Read(ref _current);
        if (prefix == null || Volatile.Read(ref _applying))
            throw ServerOpContract.SlotTransferInProgress();

        return RangeMutationAuthority.Prepare(prefix, _catalog(), record);
    }

    internal async ValueTask<RangeServingPrefix> ApplyMutationAsync(
        FollowerLogEntry entry, IRequestCache<StoredValue>? cache, GroupIdempotencyState? outcomes, CancellationToken token, ulong replayThrough = 0)
    {
        Volatile.Write(ref _applying, true);
        long started = Telemetry == null || cache == null ? 0 : Stopwatch.GetTimestamp();
        var position = new HandoffLogPosition(entry.LogIndex, entry.Term);
        var prefix = _current ?? throw new ReplicaUnseededException("Missing range mutation prefix.");
        var image = prefix.Image;
        var record = RangeMutationCodec.Read(entry.Payload, position, out var authority);
        var catalog = _catalog();
        if (position.Index != image.Applied.Index + 1 || !position.Follows(image.Applied) ||
            authority != RangeMutationAuthority.Resolve(prefix, catalog, record))
            throw new InvalidDataException("A committed mutation lacks the exact applied range authority.");

        var effect = ReplicaCacheApplier.Resolve(in record, out var value, out var encodedLength);
        image = RangeCharges.Apply(image, in record, effect);

        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in record, true);
        // System expiration has a reserved operation scope, not a routable client identity.
        if (receipt.Kind == GroupRecordKind.UserMutation)
        {
            if (!RangeRejectionFloor.Allows(image.Floors, RangePartitioner.HashUtf8(record.KeyPayload.Span), record.OperationId))
                throw new InvalidDataException("A committed mutation predates the retained range history.");

            foreach (var prior in image.Receipts)
            {
                if (prior.OperationId == receipt.OperationId && prior.OperationScope == receipt.OperationScope)
                    throw new InvalidDataException("Duplicate committed range operation.");
            }

            image = image with { Receipts = [.. image.Receipts, receipt] };
        }

        var replay = prefix.ForkReplay();
        replay.CompletePrefix(position);
        var next = prefix.AfterMutation(image with { Applied = position }, replay);
        if (cache != null)
        {
            if (value != null)
            {
                value = value.WithReplicaOrigin(new ReplicaEntryOrigin(_group, entry.LogIndex));
                encodedLength = null;
            }

            if (replayThrough != 0 && effect is ReplicaEffectKind.Upsert or ReplicaEffectKind.Delete or ReplicaEffectKind.DeleteMany)
                await ReplayMutationAsync(cache, record, effect, value, encodedLength, replayThrough, token).ConfigureAwait(false);
            else
                await ReplicaCacheApplier.ExecuteAsync(cache, record, effect, value, encodedLength, true, token).ConfigureAwait(false);
            outcomes?.RecordCommittedOutcome(in receipt);
            if (Telemetry is { } meter)
            {
                Guid? victim = record.EvictedKey is { } evicted
                    ? RangeMutationAuthority.RouteFor(prefix, catalog, record.CacheName, evicted)?.Route.Id ?? Guid.Empty
                    : null;
                meter.Applied(_group, authority.Route.Id, entry.Payload.Length,
                    receipt.Kind == GroupRecordKind.Expiration && effect == ReplicaEffectKind.Delete, victim, Stopwatch.GetElapsedTime(started).Ticks);
            }
        }

        Volatile.Write(ref _current, next);
        if (cache != null)
            Volatile.Write(ref _applying, false);
        return next;
    }

    // Rebuild charges and receipts for the original log prefix, but never replay a retired
    // physical effect into the shared cache. A batch may cover only some of the keys.
    private async Task ReplayMutationAsync(IRequestCache<StoredValue> cache, ReplicaLogRecord record, ReplicaEffectKind effect,
        NodeCacheEntry<StoredValue>? value, int? encodedLength, ulong through, CancellationToken token)
    {
        if (effect == ReplicaEffectKind.DeleteMany)
        {
            var keys = ReplicaAtomicRemove.ReadKeys(in record);
            var retained = new bool[keys.Length];
            for (int i = 0; i < keys.Length; i++)
                retained[i] = await RetainedAsync(keys[i]).ConfigureAwait(false);

            for (int i = 0; i < keys.Length; i++)
            {
                if (retained[i])
                    _ = await ReplicaCacheApplier.RemoveReplicaAsync(cache, record.OperationId, new CacheKey(record.CacheName, keys[i]), token).ConfigureAwait(false);
            }

            return;
        }

        var victim = record.EvictedKey;
        if (victim != null && !await RetainedAsync(victim).ConfigureAwait(false))
            victim = null;
        if (await RetainedAsync(Encoding.UTF8.GetString(record.KeyPayload.Span)).ConfigureAwait(false))
            await ReplicaCacheApplier.ExecuteAsync(cache, record with { EvictedKey = victim }, effect, value, encodedLength, true, token).ConfigureAwait(false);
        else if (victim != null)
            _ = await ReplicaCacheApplier.RemoveReplicaAsync(cache, record.OperationId, new CacheKey(record.CacheName, victim), token).ConfigureAwait(false);

        async ValueTask<bool> RetainedAsync(string name)
        {
            var key = new CacheKey(record.CacheName, name);
            if (await WasTransferredAsync(key, record.LogIndex, through, token).ConfigureAwait(false))
                return false;

            if (_payload.CurrentOrigin(key) is { } origin && origin.Group != _group)
                throw new ReplicaUnseededException("Range replay cannot replace another group's entry.");
            return true;
        }
    }

    // An earlier activation and a user mutation must honor the same later handoff during WAL recovery.
    private async ValueTask<bool> WasTransferredAsync(CacheKey key, ulong index, ulong through, CancellationToken token)
    {
        if (_catalog() is { Ranges: { } ranges } catalog && catalog.ClusterId == _cluster)
        {
            foreach (var decision in ranges.Metadata.Decisions)
            {
                if (!decision.Change.IsTransfer || decision.Aborted || decision.Published == 0 ||
                    decision.Change.Parents[0].Owner != _group || decision.Barrier is not { } freeze || freeze.Index <= index)
                    continue;

                var id = RangeHandoffProof.Identity(_cluster, decision.Change);
                if (!new RangeBatchFrontier.Bounds(id).Contains(RangeKeyInventory.Position.For(new(key.Namespace, key.Key))))
                    continue;

                // A published target can already have acknowledged a deletion. There is no
                // physical origin for that key. The catalog activation and the exact committed
                // source fence still exclude the old effect, even before retirement.
                if (decision.Cleanup == null)
                {
                    if (decision.Applied is not { } applied || !applied.IsValid())
                        throw new ReplicaUnseededException("Waiting for the published range activation.");

                    if (_payload.CurrentOrigin(key) is { } target && (target.Group != id.Target || target.Index < applied.Index))
                        continue;
                }

                var required = decision.Cleanup ?? freeze;
                var step = decision.Cleanup == null ? RangeTransferStep.Freeze : RangeTransferStep.Retire;
                if (required.Index > through || _log == null)
                    throw new ReplicaUnseededException("Range replay needs the committed source barrier.");

                var entries = await _log.GetCommittedEntriesAsync(required.Index - 1, 1, token).ConfigureAwait(false);
                if (entries.Count != 1 || entries[0].LogIndex != required.Index || entries[0].Term != required.Term)
                    throw new ReplicaUnseededException("Source barrier is missing from the committed prefix.");

                var proof = RangeTransferRecord.Decode(entries[0].PayloadSpan);
                if (proof.Step != step || proof.Position != required || proof.Identity != id ||
                    !RangeHandoffProof.Matches(decision, proof, false))
                    throw new InvalidDataException("Source barrier contradicts the published range.");
                return true;
            }
        }

        return false;
    }

    private void Advance(HandoffLogPosition position, ReplicaVotingRecord? voting)
    {
        var image = _current?.Image;
        if (!position.IsValid() || position.Index != (image?.Applied.Index ?? 0) + 1 ||
            (image != null && !position.Follows(image.Applied)))
            throw new InvalidDataException("Range authority cannot skip a committed position.");

        if (image == null)
        {
            if (voting is not { IsJoint: false, Index: 1 })
                throw new InvalidDataException("Range recovery needs a stable first configuration.");
            image = new RangeGroupImage(_cluster, _group, voting.Index, position, [], [], [], []);
        }

        image = image with { Applied = position, Configuration = voting?.Index ?? image.Configuration };
        image = WithInitial(image, _catalog());
        var replay = _current?.ForkReplay();
        if (voting != null)
            replay = replay?.Reconfigure(voting.Index);
        replay?.CompletePrefix(position);
        Volatile.Write(ref _current, new RangeServingPrefix(image, replay));
    }

    private async ValueTask<RangeServingPrefix> ApplyCoreAsync(RangeTransferRecord record, bool restoring, ulong replayThrough, CancellationToken token)
    {
        long started = Telemetry == null || restoring ? 0 : Stopwatch.GetTimestamp();
        var current = _current ?? throw new ReplicaUnseededException("The participant has not recovered its voting prefix.");
        var proof = RequireProof(record);
        var configuration = _group == record.Identity.Target ? record.Identity.TargetConfiguration : record.Identity.SourceConfiguration;
        if (current.Image.Configuration != configuration || record.Position.Index != current.Image.Applied.Index + 1)
            throw new InvalidDataException("Transfer is outside the applied configuration.");

        var replay = current.ForkReplay();
        var frame = record.Encode();
        replay.Append(frame, record.Position);
        if (record is { Step: RangeTransferStep.Chunk, Sequence: 0 })
        {
            // Until activation the retained WAL is the durable reservation, including after election.
            if (!current.TryReserve(record.Chunk.Span, out var reservation))
                throw new InvalidDataException("A committed stage exceeds the retained receipt budget.");
            replay.ReserveReceipts(record.Identity.Attempt, reservation);
        }

        var image = WithInitial(current.Image, _catalog()) with { Applied = record.Position };
        if (record.Step == RangeTransferStep.Freeze && !image.Owned.AsSpan().Contains(record.Identity.Parent))
            throw new InvalidDataException("Source does not hold the frozen generation.");

        if (record.Step is RangeTransferStep.Freeze or RangeTransferStep.ReleaseFence or RangeTransferStep.Retire)
            image = RangeOccupiedCharges.Source(image, record);

        if (record.Step is RangeTransferStep.ReleaseFence or RangeTransferStep.Retire)
            Interlocked.Exchange(ref _speculative, null)?.Lease.Dispose();

        if (record.Step != RangeTransferStep.Chunk)
            image = image with { History = [.. image.History, frame] };

        if (record.Step is RangeTransferStep.Publish or RangeTransferStep.Abort && record.Sequence > 0)
            image = image.Summarize(record.Identity.Attempt);

        if (record.Step == RangeTransferStep.Activate)
        {
            if (!restoring)
                await _persistSource(record, token).ConfigureAwait(false);
            await using var stream = await RangeParticipantStage.OpenAsync(_log!, record, token).ConfigureAwait(false);
            var manifest = new RangeTransferManifest(record.Identity, record.Freeze, stream.Length, record.Sequence, record.Digest);
            var result = await RangeTransferPayload.ReadMetadataAsync(manifest, record, stream, token).ConfigureAwait(false);
            if (!restoring && BeforeImport is { } before)
                await before(token).ConfigureAwait(false);
            image = RangePayloadEffects.Import(image, record, result, replay);
            if (!restoring && AfterImport is { } after)
                await after(token).ConfigureAwait(false);
            if (!restoring)
                _ = await _payload.ActivateAsync(manifest, record, stream, IsCurrent, token,
                    replayThrough == 0 ? null : (_log!, replayThrough), ItemApplied,
                    replayThrough == 0 ? null : WasTransferredAsync).ConfigureAwait(false);
        }
        else if (record.Step == RangeTransferStep.Retire)
        {
            image = RangePayloadEffects.Retire(image, record, replay, _log?.Idempotency);
            if (record.Identity.Through == null)
                image = Remove(image, record.Identity.Parent);
            if (!restoring)
                await _payload.RetireAsync(record, IsCurrent, token).ConfigureAwait(false);
        }
        else if (record.Step == RangeTransferStep.Publish && record.Identity.Through == null)
        {
            image = Add(image, proof.Change.Successors[0]);
        }

        if (!restoring)
            Telemetry?.Transfer(_group, record.Identity.Parent.Id, frame.Length, Stopwatch.GetElapsedTime(started).Ticks);

        var next = current.AfterTransfer(image, replay);
        Volatile.Write(ref _current, next);
        if (!restoring && record.Step == RangeTransferStep.Activate && BeforeApplied is { } installed)
            await installed(token).ConfigureAwait(false);
        return next;

        bool IsCurrent(RangeTransferRecord candidate) =>
            ReferenceEquals(current, _current) && RangeHandoffProof.Find(_catalog(), candidate.Identity) is { } item &&
            RangeHandoffProof.Matches(item, candidate, false);
    }

    private RangeDecision RequireProof(RangeTransferRecord record)
    {
        if (record.Group != _group || record.Identity.Cluster != _cluster)
            throw new InvalidDataException("Participant belongs to another group.");
        var proof = RangeHandoffProof.Find(_catalog(), record.Identity);
        if (proof == null || record.Decision?.Index > proof.Decision || record.Publication?.Index > proof.Published)
            throw new ReplicaUnseededException("Waiting for committed transfer evidence.");

        return RangeHandoffProof.Matches(proof, record, false)
            ? proof : throw new InvalidDataException("Range record contradicts its committed decision.");
    }

    internal static RangeQuotaShare? QuotaFor(CatalogCheckpoint? catalog, Guid group) =>
        catalog?.Ranges?.Metadata.NamespaceQuota is { } policy
            ? new RangeQuotaShare(policy.Limit, policy.Initial(catalog.ClusterId, group))
            : null;

    private static RangeGroupImage WithInitial(RangeGroupImage image, CatalogCheckpoint? catalog)
    {
        if (image.Quota == null && QuotaFor(catalog, image.Group) is { } quota)
        {
            quota.Validate(image.Grants);
            image = image with { Quota = quota };
        }

        if (image.Owned.Length != 0 || image.History.Length != 0 || catalog?.Ranges == null)
            return image;
        if (catalog.Ranges.Revision > 0)
            return Initial(image, catalog);

        return RangeInitialPlacement.Founder(catalog, image.Group) is { } route ? Add(image, route) : image;
    }

    private static RangeGroupImage Initial(RangeGroupImage image, CatalogCheckpoint catalog)
    {
        var ranges = catalog.Ranges!;
        var created = new HashSet<Guid>();
        var candidates = new Dictionary<Guid, RangeRoute>();
        foreach (var item in ranges.Metadata.Decisions)
        {
            if (item.Published == 0 || item.Change.Through != null)
                continue;
            foreach (var child in item.Change.Successors)
                _ = created.Add(child.Id);
            foreach (var parent in item.Change.Parents)
                candidates[parent.Id] = parent;
        }

        foreach (var route in ranges.Routes)
            candidates[route.Id] = route;
        foreach (var route in candidates.Values)
        {
            if (route.Owner == image.Group && !created.Contains(route.Id))
                image = Add(image, route);
        }

        return image;
    }

    private static RangeGroupImage Add(RangeGroupImage image, RangeRoute route)
    {
        var owned = new List<RangeRoute>(image.Owned);
        if (route.Owner != image.Group)
            throw new InvalidDataException("Wrong target for a published range.");
        foreach (var other in owned)
        {
            if (other.Start < route.End && other.End > route.Start)
                throw new InvalidDataException("Overlapping local range ownership.");
        }

        owned.Add(route);
        owned.Sort(static (a, b) => a.Start.CompareTo(b.Start));
        if (!RangeRejectionFloor.Covers(image.Floors, route.Start, route.End))
        {
            if (route.Epoch != 1)
                throw new InvalidDataException("Transferred authority requires complete rejection floors.");
            var floors = new List<RangeRejectionFloor>(image.Floors) { new(route.Start, route.End, -1) };
            floors.Sort(static (a, b) => a.Start.CompareTo(b.Start));
            image = image with { Floors = [.. floors] };
        }

        return image with { Owned = [.. owned] };
    }

    private static RangeGroupImage Remove(RangeGroupImage image, RangeRoute route)
    {
        var owned = new List<RangeRoute>(image.Owned);
        if (!owned.Remove(route))
            throw new InvalidDataException("Cannot retire a different range generation.");
        return image with { Owned = [.. owned] };
    }

    private sealed record Prepared(RangePrecopy Copy, IDisposable Lease);
}
