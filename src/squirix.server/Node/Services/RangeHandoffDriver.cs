using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Step = Squirix.Server.Node.Services.RangeHandoffProgress.Action;

namespace Squirix.Server.Node.Services;

/// <summary>Reconstructs each step from quorum reads. No in-memory continuation grants ownership.</summary>
internal sealed class RangeHandoffDriver
{
    private readonly RangeBatchScheduler _scheduler;
    private readonly string _localNode;
    private readonly Peers _peers;
    private readonly RangeHandoffEvents? _events;
    private SealedExport? _lastExport;

    internal RangeHandoffDriver(RangeBatchScheduler scheduler, string localNode, Peers peers, RangeHandoffEvents? events = null)
    {
        _scheduler = scheduler;
        _localNode = localNode;
        _peers = peers;
        _events = events;
    }

    internal static Peers Local(ReplicaGroupCommitters committers, Func<RangeTransferRecord, CancellationToken, Task<Stream>> export)
    {
        ReplicaGroupCommitter Require(string group)
        {
            return committers.FindAuthorized(group) ?? Utils.ThrowHelper.Throw<ReplicaGroupCommitter>(ServerOpContract.SlotTransferInProgress());
        }

        return new Peers(
            (group, id, token) => ReadLocalAsync(Require(group.ToString("N")), group, id, token),
            (command, _, token) => Require(command.Group.ToString("N")).CommitRangeTransferAsync(command, token),
            (command, token) => Require(CatalogLogCommand.GroupId).CommitCatalogAsync(command, token),
            export);
    }

    internal static async Task<Stream> ExportLocalAsync(
        RangeTransferPayload payload,
        RangeTransferRecord freeze,
        Func<RangeBatchPin?> current,
        Func<Stream> createPrivateSpool,
        CancellationToken token,
        RangePrecopy? copy = null,
        long maximumBytes = long.MaxValue)
    {
        var stream = createPrivateSpool();
        try
        {
            var length = await payload.ExportAsync(freeze, RequirePin, stream, token, copy, maximumBytes).ConfigureAwait(false);
            if (!stream.CanRead || stream.Length != length)
                throw new InvalidDataException("A range export requires a complete readable spool.");

            stream.Position = 0;
            return stream;
        }
        catch
        {
            await stream.DisposeAsync().ConfigureAwait(false);
            throw;
        }

        RangeBatchPin RequirePin()
        {
            // An adjacent apply may finish before spool disposal. Classify loss at observation,
            // not by sampling the participant again after unwinding an InvalidDataException.
            return current() ?? Utils.ThrowHelper.Throw<RangeBatchPin>(ServerOpContract.SlotTransferInProgress());
        }
    }

    internal static async Task<RangeTransferRecord?> ReadLocalAsync(
        ReplicaGroupCommitter leader,
        Guid group,
        RangeTransferIdentity id,
        CancellationToken token)
    {
        var pipeline = leader.RunningPipeline;
        await leader.ConfirmReadAsync(token).ConfigureAwait(false);

        // A competing delivery can advance the applier between the quorum read and the
        // durable receipt check. Serialize the proof with local apply and recovery.
        using var recovery = await leader.CatchUpGate.LockAsync(token).ConfigureAwait(false);
        using var guard = await leader.Gate.LockAsync(token).ConfigureAwait(false);
        var configuration = group == id.Target ? id.TargetConfiguration : id.SourceConfiguration;
        if (pipeline?.VotingConfiguration is not { IsJoint: false } voting || voting.Index != configuration ||
            leader.Applier.RangePrefix is not { } prefix ||
            !prefix.Matches(id.Cluster, group, configuration, new HandoffLogPosition(leader.Applier.AppliedIndex, pipeline.Term)) ||
            !ReferenceEquals(pipeline, leader.RunningPipeline))
            throw ServerOpContract.SlotTransferInProgress();

        var record = prefix.ForkReplay().Latest(id.Attempt);
        if (record is { Step: RangeTransferStep.Activate })
        {
            // Publication uses this read as proof, including after a lost append reply or an election.
            // The cache journal must cover activation before reporting its durable applied position.
            if (record.Identity != id || group != id.Target || leader.HandoffDurability is not { } durability ||
                !leader.Registry.TryGetLog(leader.GroupId, out var log) || leader.Applier.AppliedIndex < record.Position.Index)
                throw ServerOpContract.SlotTransferInProgress();

            await leader.Applier.FlushAsync(log, durability, token).ConfigureAwait(false);
            if (!ReferenceEquals(pipeline, leader.RunningPipeline) ||
                leader.Election?.ReadRoute() is not { HasAuthority: true } route || route.Term != pipeline.Term)
                throw ServerOpContract.SlotTransferInProgress();
            if (pipeline.VotingConfiguration is not { IsJoint: false } current || current.Index != configuration)
                throw ServerOpContract.SlotTransferInProgress();
            if (leader.Applier.RangePrefix?.ForkReplay().Latest(id.Attempt) != record)
                throw ServerOpContract.SlotTransferInProgress();
        }

        return record;
    }

    internal async Task<bool> AdvanceAsync(CatalogCheckpoint catalog, IReadOnlyList<RangeBatchScheduler.Work> candidates, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (!_scheduler.TryAcquire(catalog, candidates, _localNode, out var lease))
            return false;

        using (lease)
        {
            if (lease.Work.Phase is RangeBatchScheduler.Phase.Fresh or RangeBatchScheduler.Phase.Continuation)
                return await ReserveAsync(catalog, lease, token).ConfigureAwait(false);

            var id = lease.Work.Identity;
            if (RangeHandoffProof.Find(catalog, id) is not { Released: 0 } decision)
                return false;

            var (source, target) = await ReadParticipantsAsync(id, decision, token).ConfigureAwait(false);
            if (!ValidReply(source, id.Parent.Owner, id) || !ValidReply(target, id.Target, id))
                return false;

            var saved = Volatile.Read(ref _lastExport);
            var matches = saved != null && saved.Seal == target && saved.Manifest.Identity == id &&
                source is { Step: RangeTransferStep.Freeze } && saved.Manifest.Freeze == source.Position;
            var export = matches ? saved!.Manifest : null;
            var step = RangeHandoffProgress.Next(catalog, id, source, target, export);
            if (step == Step.Copy)
                return await CopyAndSealAsync(catalog, lease, decision, source!, target, token).ConfigureAwait(false);

            // After a lost seal reply the replacement coordinator must obtain independent source evidence.
            if (step == Step.Wait && decision.Decision == 0 && source is { Step: RangeTransferStep.Freeze } &&
                target is { Step: RangeTransferStep.Seal } && source.Identity == id && target.Identity == id &&
                source.Position == source.Freeze && target.Freeze == source.Position)
            {
                try
                {
                    export = await CopyAsync(source, null, false, 1, token).ConfigureAwait(false);
                }
                catch (RangeExportLimitException)
                {
                    return await AbortExportAsync(catalog, decision, id, token).ConfigureAwait(false);
                }

                step = RangeHandoffProgress.Next(catalog, id, source, target, export);
            }

            return await ApplyStepAsync(catalog, lease, decision, source, target, (step, export), token).ConfigureAwait(false);
        }
    }

    private static bool ValidReply(RangeTransferRecord? record, Guid group, RangeTransferIdentity id)
    {
        if (record == null)
            return true;
        if (record.Group != group || record.Identity != id || !record.Position.IsValid())
            return false;

        // The applied chunk cursor contains a rolling digest and the next sequence, not a wire payload.
        if (record.Step == RangeTransferStep.Chunk)
        {
            return record.Freeze.IsValid() && record.Sequence > 0 && record.Chunk.IsEmpty &&
                record.Seal == null && record.Decision == null && record.Publication == null &&
                record.Digest is { Length: 64 } && HandoffBoundary.IsHex(record.Digest);
        }

        _ = record.Encode();
        return true;
    }

    private async Task<(RangeTransferRecord? Source, RangeTransferRecord? Target)> ReadParticipantsAsync(
        RangeTransferIdentity id, RangeDecision decision, CancellationToken token)
    {
        if (decision.Decision == 0 || decision.Aborted)
        {
            // Both quorum proofs are required. Join both calls even if a peer refuses synchronously.
            var replies = await Task.WhenAll(ReadAsync(id.Target), ReadAsync(id.Parent.Owner)).ConfigureAwait(false);
            return (replies[1], replies[0]);
        }

        // The committed decision pins both proofs. Only cleanup needs the source again.
        var target = await ReadAsync(id.Target).ConfigureAwait(false);
        var source = target?.Step == RangeTransferStep.Publish ? await ReadAsync(id.Parent.Owner).ConfigureAwait(false) : null;
        return (source, target);

        async Task<RangeTransferRecord?> ReadAsync(Guid group)
        {
            var record = await _peers.ReadAsync(group, id, token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            return record;
        }
    }

    private async Task<bool> CopyAndSealAsync(
        CatalogCheckpoint catalog,
        RangeBatchScheduler.Lease lease,
        RangeDecision decision,
        RangeTransferRecord source,
        RangeTransferRecord? target,
        CancellationToken token)
    {
        var id = lease.Work.Identity;
        RangeTransferManifest export;
        try
        {
            export = await CopyAsync(source, target, true, lease.ReadAhead, token).ConfigureAwait(false);
        }
        catch (RangePrefixMismatchException) when (decision.Decision == 0)
        {
            // Confirm against an independent export of the same fence before discarding durable progress.
            try
            {
                _ = await CopyAsync(source, target, false, 1, token).ConfigureAwait(false);
                return false;
            }
            catch (RangePrefixMismatchException)
            {
                return await AbortExportAsync(catalog, decision, id, token).ConfigureAwait(false);
            }
        }
        catch (RangeExportLimitException) when (decision.Decision == 0)
        {
            return await AbortExportAsync(catalog, decision, id, token).ConfigureAwait(false);
        }

        var seal = new RangeTransferRecord(id, default, RangeTransferStep.Seal, source.Position, export.Count, export.Digest);
        var receipt = await AppendAsync(seal, token).ConfigureAwait(false);

        // Save only the manifest of a verified seal, never the data. A different attempt, a lost reply
        // or a new coordinator falls back to exporting the independently fenced source again.
        Volatile.Write(ref _lastExport, new SealedExport(receipt, export));
        _events?.Observe(id, "target-ready");
        return true;
    }

    private async Task<bool> ApplyStepAsync(
        CatalogCheckpoint catalog,
        RangeBatchScheduler.Lease lease,
        RangeDecision decision,
        RangeTransferRecord? source,
        RangeTransferRecord? target,
        (Step Step, RangeTransferManifest? Export) progress,
        CancellationToken token)
    {
        var id = lease.Work.Identity;
        var step = progress.Step;
        if (step is Step.Wait or Step.Done)
            return false;

        if (step is Step.Commit or Step.Publish or Step.Release)
            return await DecideAsync(catalog, id, decision, source, target!, progress, token).ConfigureAwait(false);

        _ = await AppendAsync(RangeHandoffProgress.ParticipantStep(catalog, id, source, target), token, step == Step.Freeze && lease.AllowPrecopy).ConfigureAwait(false);
        if (step == Step.Freeze)
            _events?.Observe(id, "frozen");
        else if (step == Step.Activate)
            _events?.Observe(id, "target-applied");
        else if (step == Step.Retire)
            _events?.Observe(id, "source-retired");
        return true;
    }

    private async Task<bool> DecideAsync(
        CatalogCheckpoint catalog,
        RangeTransferIdentity id,
        RangeDecision decision,
        RangeTransferRecord? source,
        RangeTransferRecord target,
        (Step Step, RangeTransferManifest? Export) progress,
        CancellationToken token)
    {
        var (step, export) = progress;
        var command = RangeHandoffProgress.CatalogStep(catalog, id, source, target, export);
        var updated = await _peers.DecideAsync(
            new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                catalog.ClusterId,
                0,
                0,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: command),
            token).ConfigureAwait(false);
        var actual = RangeHandoffProof.Find(updated, id);
        var confirmed = actual != null && actual.Reservation == decision.Reservation && step switch
        {
            Step.Commit => actual.Decision > 0 && !actual.Aborted && actual.Barrier == command.Barrier &&
                actual.Ready == command.Ready && string.Equals(actual.Digest, command.Digest, StringComparison.Ordinal),
            Step.Publish => actual.Decision == command.Decision && actual.Published > 0 && actual.Applied == command.Applied,
            _ => actual.Decision == command.Decision && actual.Released > 0 && actual.Cleanup == command.Cleanup,
        };
        if (confirmed)
        {
            _events?.Observe(id, step switch
            {
                Step.Commit => "decision",
                Step.Publish => "activated",
                _ => "source-released",
            });
        }

        return confirmed;
    }

    private async Task<bool> ReserveAsync(CatalogCheckpoint catalog, RangeBatchScheduler.Lease lease, CancellationToken token)
    {
        var id = lease.Work.Identity;
        if (_peers.PlanAsync == null || !RangeParticipant.Planning.CanPlan(catalog, id) || _peers.CanReserve?.Invoke(catalog, id.Plan) == false)
            return false;

        var metadata = catalog.Ranges!.Metadata;
        var keys = metadata.Expansion?.ExportFailures(metadata) == 1 ? 1 : lease.KeyBudget;
        var page = await _peers.PlanAsync(id, keys, lease.ByteBudget, token).ConfigureAwait(false);
        if (page.More != (page.Through != null) || page.Count < 0 || page.Count > keys ||
            (page.More && page.Count == 0) || page.Bytes < 0 || (page.Count > 1 && page.Bytes > lease.ByteBudget))
            return false;

        var next = id.Parent with { Id = Guid.NewGuid(), Owner = id.Target, Epoch = checked(id.Parent.Epoch + 1) };
        var change = new RangeChange(id.Plan, id.Attempt, id.SourceConfiguration, id.TargetConfiguration, [id.Parent], [next])
        {
            After = id.After,
            Through = page.Through,
        };
        if (!RangeBatchLedger.ValidBounds(change) || _peers.CanReserve?.Invoke(catalog, id.Plan) == false)
            return false;

        var command = new RangeCatalogCommand(RangeCatalogAction.Reserve, catalog.Revision, change);
        var updated = await _peers.DecideAsync(
            new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                catalog.ClusterId,
                0,
                0,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: command),
            token).ConfigureAwait(false);
        var reserved = RangeHandoffProof.Find(updated, id with { Through = page.Through }) is { Released: 0 } reservation &&
            reservation.Change.SameAs(change);
        if (reserved)
            _events?.Observe(id, "begun");
        return reserved;
    }

    private async Task<bool> AbortExportAsync(CatalogCheckpoint catalog, RangeDecision decision, RangeTransferIdentity id, CancellationToken token)
    {
        var abort = new RangeCatalogCommand(RangeCatalogAction.Abort, catalog.Revision, decision.Change);
        var updated = await _peers.DecideAsync(
            new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                catalog.ClusterId,
                0,
                0,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: abort),
            token).ConfigureAwait(false);
        var aborted = RangeHandoffProof.Find(updated, id) is { Aborted: true } actual && actual.Reservation == decision.Reservation;
        if (aborted)
            _events?.Observe(id, "aborted");
        return aborted;
    }

    private async Task<RangeTransferManifest> CopyAsync(
        RangeTransferRecord source,
        RangeTransferRecord? previous,
        bool send,
        int readAhead,
        CancellationToken token)
    {
        var stream = await _peers.ExportAsync(source, token).ConfigureAwait(false);
        await using var lifetime = stream.ConfigureAwait(false);
        var resume = previous?.Sequence ?? 0;
        var prefix = ReplicaTargetStageDigest.Empty;
        if (previous != null && (previous.Step != RangeTransferStep.Chunk || resume <= 0))
            throw new InvalidDataException("Invalid applied chunk prefix.");

        var manifest = await RangeTransferChunks.SendAsync(
            source,
            stream,
            stream.Length,
            async (sequence, bytes, digest, cancellation) =>
            {
                if (sequence < resume)
                {
                    prefix = ReplicaTargetStageDigest.Extend(prefix, digest);
                    if (sequence + 1 == resume && !string.Equals(previous!.Digest, prefix, StringComparison.Ordinal))
                        throw new RangePrefixMismatchException("The resumed range prefix differs from the frozen source.");

                    return;
                }

                if (!send)
                    return;

                var chunk = new RangeTransferRecord(source.Identity, default, RangeTransferStep.Chunk, source.Position, sequence, digest, bytes);
                _ = await AppendAsync(chunk, cancellation).ConfigureAwait(false);
            },
            token,
            readAhead).ConfigureAwait(false);

        return manifest.Count >= resume ? manifest : throw new RangePrefixMismatchException("The export is shorter than its committed prefix.");
    }

    private async Task<RangeTransferRecord> AppendAsync(RangeTransferRecord proposal, CancellationToken token, bool precopy = false)
    {
        var result = await _peers.AppendAsync(proposal, precopy, token).ConfigureAwait(false);
        var expected = proposal with
        {
            Position = result.Position,
            Freeze = proposal.Step == RangeTransferStep.Freeze ? result.Position : proposal.Freeze,
            Seal = proposal.Step == RangeTransferStep.Seal ? result.Position : proposal.Seal,
            Chunk = result.Chunk,
        };
        return result.Position.IsValid() && result == expected && proposal.Chunk.Span.SequenceEqual(result.Chunk.Span)
            ? result
            : throw ServerOpContract.CommitOutcomeUnknown();
    }

    private sealed class RangePrefixMismatchException : IOException
    {
        internal RangePrefixMismatchException()
        {
        }

        internal RangePrefixMismatchException(string message, Exception innerException)
            : base(message, innerException)
        {
        }

        internal RangePrefixMismatchException(string message)
            : base(message)
        {
        }

        internal RangePrefixMismatchException(string message, int hresult)
            : base(message, hresult)
        {
        }
    }

    /// <summary>Only authenticated leaders may implement these calls. Null denotes a proven absent attempt, never an unavailable peer.</summary>
    /// <param name="ReadAsync">Reads the current participant state.</param>
    /// <param name="AppendAsync">Appends the participant record.</param>
    /// <param name="DecideAsync">Requests a catalog decision.</param>
    /// <param name="ExportAsync">Exports the frozen data.</param>
    internal sealed record Peers(
        Func<Guid, RangeTransferIdentity, CancellationToken, Task<RangeTransferRecord?>> ReadAsync,
        Func<RangeTransferRecord, bool, CancellationToken, Task<RangeTransferRecord>> AppendAsync,
        Func<CatalogLogCommand, CancellationToken, Task<CatalogCheckpoint>> DecideAsync,
        Func<RangeTransferRecord, CancellationToken, Task<Stream>> ExportAsync)
    {
        internal Func<RangeGrantDecision, CancellationToken, Task<RangeGrantResult>>? GrantAsync { get; init; }

        internal Func<RangeDecision, CancellationToken, Task<RangeGeometryRecord>>? GeometryAsync { get; init; }

        internal Func<Guid, ulong, CancellationToken, Task<RangeGroupLifecycleProof>>? RetirementAsync { get; init; }

        internal Func<RangeTransferIdentity, int, int, CancellationToken, Task<RangeBatchFrontier>>? PlanAsync { get; init; }

        internal Func<CatalogCheckpoint, Guid, bool>? CanReserve { get; init; }
    }

    private sealed record SealedExport(RangeTransferRecord Seal, RangeTransferManifest Manifest);
}
