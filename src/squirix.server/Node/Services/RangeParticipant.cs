using System;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>One data group's applied participant state. Writers hold the group driver lease.</summary>
internal sealed partial class RangeParticipant : IRangeParticipant
{
    private readonly Func<CatalogCheckpoint?> _catalog;
    private readonly Guid _cluster;
    private readonly Guid _group;
    private readonly RangeTransferPayload _payload;
    private readonly Func<RangeTransferRecord, CancellationToken, Task> _persistSource;
    private bool _applying;
    private RangeServingPrefix? _current;
    private IFollowerLog? _log;
    private Prepared? _speculative;

    internal RangeParticipant(
        Guid cluster,
        Guid group,
        Func<CatalogCheckpoint?> catalog,
        RangeTransferPayload payload,
        Func<RangeTransferRecord, CancellationToken, Task> persistSource)
    {
        _cluster = cluster;
        _group = group;
        _catalog = catalog;
        _payload = payload;
        _persistSource = persistSource;
    }

    internal Func<CancellationToken, ValueTask>? AfterImport { get; set; }

    internal Func<CancellationToken, ValueTask>? BeforeApplied { get; set; }

    internal Func<CancellationToken, ValueTask>? BeforeImport { get; set; }

    internal bool IsRetired => _catalog() is { } state && RangeGroupLifecycle.IsRetired(state, _group);

    internal Func<CancellationToken, ValueTask>? ItemApplied { get; set; }

    internal bool MapPublished => _catalog() is { Ranges.Revision: > 0 } state && state.ClusterId == _cluster && !RangeGroupLifecycle.IsRetired(state, _group);

    internal RangeTelemetry? Telemetry { get; init; }

    internal RangeHostWork Work { get; init; } = new();

    public ValueTask<RangeServingPrefix?> AdvanceAsync(HandoffLogPosition applied, ReplicaVotingRecord? voting, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        Volatile.Write(ref _applying, true);
        Recovery.AdvancePosition(this, applied, voting);
        Volatile.Write(ref _applying, false);
        return ValueTask.FromResult(_current);
    }

    public async ValueTask<RangeServingPrefix> ApplyAsync(RangeTransferRecord record, CancellationToken token, ulong replayThrough = 0)
    {
        Volatile.Write(ref _applying, true);
        var next = await Transfer.ApplyCoreAsync(this, record, false, replayThrough, token).ConfigureAwait(false);
        Volatile.Write(ref _applying, false);

        // A committed step can outlive its RPC. Record the live apply even if the coordinator lost the reply.
        if (replayThrough == 0)
            _payload.Events?.Applied(record);
        return next;
    }

    public bool Authorizes(RangeTransferRecord record)
    {
        var catalog = _catalog();
        if (record.Group != _group || record.Identity.Cluster != _cluster || catalog == null || RangeGroupLifecycle.IsRetired(catalog, _group) ||
            RangeHandoffProof.Find(catalog, record.Identity) is not { } item || !RangeHandoffProof.Matches(item, record, true))
            return false;

        if (record.Step == RangeTransferStep.Chunk && catalog.Ranges?.Metadata.Budget is { } budget)
        {
            var end = (long.CreateChecked(record.Sequence) * HandoffFields.ImageChunkBytes) + record.Chunk.Length;
            return record.Sequence >= 0 && end <= budget.TransferBytes(catalog, record.Identity.Parent.Owner, record.Identity.Target);
        }

        if (record.Step != RangeTransferStep.Freeze)
            return true;

        var current = Volatile.Read(ref _current);
        return catalog.Ranges is { Revision: > 0 } ranges && ranges.Routes.AsSpan().Contains(record.Identity.Parent) && current != null && !Volatile.Read(ref _applying) &&
               current.ForkReplay().Latest(record.Identity.Attempt) == null && current.Image.Configuration == record.Identity.SourceConfiguration &&
               RangeImageOwnership.WithInitial(current.Image, catalog).Owned.AsSpan().Contains(record.Identity.Parent);
    }

    public ReadOnlyMemory<byte> Capture(ulong applied) => Recovery.CaptureCore(this, applied, false);

    public ReadOnlyMemory<byte> CaptureForTransfer(ulong applied) => Recovery.CaptureCore(this, applied, true);

    public ValueTask<RangeServingPrefix?> RestoreAsync(IFollowerLog log, ulong appliedIndex, CancellationToken token) => Recovery.RestoreAsync(this, log, appliedIndex, token);

    internal async ValueTask<RangeServingPrefix> ApplyMutationAsync(
        FollowerLogEntry entry,
        IRequestCache<StoredValue>? cache,
        GroupIdempotencyState? outcomes,
        CancellationToken token,
        ulong replayThrough = 0)
    {
        Volatile.Write(ref _applying, true);
        var started = Telemetry == null || cache == null ? 0 : Stopwatch.GetTimestamp();
        var position = new HandoffLogPosition(entry.LogIndex, entry.Term);
        var prefix = _current ?? ThrowHelper.Throw<RangeServingPrefix>(new ReplicaUnseededException("Missing range mutation prefix."));
        var image = prefix.Image;
        var record = RangeMutationCodec.Read(entry.Payload, position, out var authority);
        var catalog = _catalog();
        if (position.Index != image.Applied.Index + 1 || !position.Follows(image.Applied) || authority != RangeMutationAuthority.Resolve(prefix, catalog, record))
            throw new InvalidDataException("A committed mutation lacks the exact applied range authority.");

        var effect = ReplicaCacheApplier.Resolve(in record, out var value, out var encodedLength);
        image = RangeCharges.Apply(image, in record, effect);

        var receipt = ReplicaOutcomeRecovery.OutcomeOf(in record, true);

        image = MutationReplay.AppendReceipt(image, in record, in receipt);

        var replay = prefix.ForkReplay();
        replay.CompletePrefix(position);
        var next = prefix.AfterMutation(image with { Applied = position }, replay);
        if (cache != null)
        {
            (value, encodedLength) = MutationReplay.WithOrigin(value, encodedLength, _group, entry.LogIndex);
            if (MutationReplay.RequiresReplay(replayThrough, effect))
                await MutationReplay.ReplayMutationAsync(this, cache, record, effect, (value, encodedLength), replayThrough, token).ConfigureAwait(false);
            else
                await ReplicaCacheApplier.ExecuteAsync(cache, record, effect, value, encodedLength, true, token).ConfigureAwait(false);
            outcomes?.RecordCommittedOutcome(in receipt);
            if (Telemetry is { } meter)
            {
                var victim = MutationReplay.Victim(prefix, catalog, in record);
                meter.Applied(
                    _group,
                    authority.Route.Id,
                    entry.Payload.Length,
                    receipt.Kind == GroupRecordKind.Expiration && effect == ReplicaEffectKind.Delete,
                    victim,
                    Stopwatch.GetElapsedTime(started).Ticks);
            }
        }

        Volatile.Write(ref _current, next);
        if (cache != null)
            Volatile.Write(ref _applying, false);
        return next;
    }

    internal async Task<Stream> ExportAsync(RangeTransferRecord freeze, CancellationToken token)
    {
        var log = _log ?? ThrowHelper.Throw<IFollowerLog>(ServerOpContract.SlotTransferInProgress());

        // Pin the durable control image, not a later unrelated write that may still await a flush.
        var prefix = Volatile.Read(ref _current)?.ControlPrefix ?? ThrowHelper.Throw<RangeServingPrefix>(ServerOpContract.SlotTransferInProgress());
        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        var pin = new RangeBatchPin(prefix.Image, status, prefix.Image.Applied, true, false)
        {
            Replay = prefix.ForkReplay(),
        };
        if (Current() == null || !pin.Covers(freeze, true))
            throw ServerOpContract.SlotTransferInProgress();

        try
        {
            using var export = Work.Export.Acquire(Work.Pressured) ?? ThrowHelper.Throw<IDisposable>(ServerOpContract.SlotTransferInProgress());
            var candidate = Interlocked.Exchange(ref _speculative, null);
            using var reservation = candidate?.Lease;
            var copy = candidate == null ? null : await candidate.Copy.VerifyAsync(log, freeze, prefix.Image.Applied.Index, token).ConfigureAwait(false);
            var state = _catalog();
            var limit = state?.Ranges?.Metadata.Budget?.TransferBytes(state, freeze.Group, freeze.Identity.Target) ?? long.MaxValue;
            return await RangeHandoffDriver.ExportLocalAsync(_payload, freeze, Current, RangeParticipantStage.CreateSpill, token, copy, limit).ConfigureAwait(false);
        }
        catch (InvalidDataException) when (Current() == null)
        {
            throw ServerOpContract.SlotTransferInProgress();
        }
        catch (InvalidDataException error)
        {
            _payload.ReportInvalidExport(freeze.Identity, error);
            throw;
        }

        RangeBatchPin? Current()
        {
            return SameControl(prefix) && ReferenceEquals(log, _log) ? pin : null;
        }
    }

    internal void InvalidateForInstall()
    {
        Volatile.Write(ref _applying, true);
        Volatile.Write(ref _current, null);
        Interlocked.Exchange(ref _speculative, null)?.Lease.Dispose();
    }

    internal async Task PrepareAsync(RangeTransferIdentity id, CancellationToken token)
    {
        var prefix = Volatile.Read(ref _current);
        if (prefix == null || IsRetired || Volatile.Read(ref _applying) || prefix.Image.Configuration != id.SourceConfiguration || prefix.Image.Group != id.Parent.Owner ||
            !prefix.Image.Owned.AsSpan().Contains(id.Parent))
            return;

        var reservation = Work.Pressured ? null : Work.Precopy.Acquire();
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

    internal byte[] PrepareMutation(in ReplicaLogRecord record)
    {
        var prefix = Volatile.Read(ref _current);
        return prefix == null || Volatile.Read(ref _applying) ? throw ServerOpContract.SlotTransferInProgress() : RangeMutationAuthority.Prepare(prefix, _catalog(), in record);
    }

    /// <summary>
    /// Reconcile a recovered cache journal with the durable Raft prefix. RetireAsync removes
    /// only rows still tagged with this group at or before the corresponding freeze.
    /// </summary>
    /// <param name="prefix">The recovered serving prefix.</param>
    /// <param name="token">Cancels the asynchronous operation.</param>
    /// <returns>An operation that completes after reclamation.</returns>
    internal async Task ReclaimRecoveredAsync(RangeServingPrefix prefix, CancellationToken token)
    {
        foreach (var record in prefix.ForkReplay().Participants)
        {
            if (record.Step == RangeTransferStep.Retire)
                await _payload.RetireAsync(record, IsCurrent, token).ConfigureAwait(false);
        }

        return;

        bool IsCurrent(RangeTransferRecord candidate)
        {
            return ReferenceEquals(prefix, _current) && RangeHandoffProof.Find(_catalog(), candidate.Identity) is { } item && RangeHandoffProof.Matches(item, candidate, false);
        }
    }

    internal CacheKey? SelectVictim(CacheKey key, Func<CacheKey, string, (bool Exists, CacheKey? Victim)>? inspect)
    {
        var prefix = Volatile.Read(ref _current);
        return prefix == null || Volatile.Read(ref _applying) ? throw ServerOpContract.SlotTransferInProgress() : RangeCharges.Select(prefix.Image, key, inspect);
    }

    internal RangeInstall? ValidateInstall(in GroupSnapshot snapshot)
    {
        if (snapshot.RangeImage.IsEmpty || !string.Equals(snapshot.GroupId, _group.ToString("N"), StringComparison.Ordinal) ||
            snapshot.VotingConfiguration is not { IsJoint: false } voting)
            return null;

        var image = RangeGroupImage.ReadBaseline(snapshot.RangeImage);
        if (image.Quota != RangeImageOwnership.QuotaFor(_catalog(), _group) || image.Group != _group || image.Cluster != _cluster || image.Configuration != voting.Index ||
            image.Applied != new HandoffLogPosition(snapshot.LastIncludedIndex, snapshot.LastIncludedTerm))
            return null;

        var install = new RangeInstall(image, _catalog, _payload);
        return install.IsCurrent() ? install : null;
    }

    private bool SameControl(RangeServingPrefix prefix) => !Volatile.Read(ref _applying) && ReferenceEquals(prefix.ControlPrefix, Volatile.Read(ref _current)?.ControlPrefix) &&
                                                           !Volatile.Read(ref _applying);

    private sealed record Prepared(RangePrecopy Copy, IDisposable Lease);
}
