using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffParticipant
{
    private readonly ExportSessions _sessions = new(TimeProvider.System);

    public void Dispose() => _sessions.Dispose();

    public async Task<RangePeerFrame?> ExecuteRangeAsync(string peer, RangePeerFrame request, CancellationToken token)
    {
        if (!_catalog.IsMetadataVoter(peer))
            throw new ServerCallException(FrameStatus.PermissionDenied, "Range handoff requires a current metadata voter.");

        if (_catalog.Manifest.Version != GenesisManifest.RangeVersion || !request.IsRequest() ||
            _committers.FindAuthorized(request.Group.ToString("N")) is not { } leader ||
            leader.RunningPipeline is not { } pipeline || (request.Term != 0 && request.Term != pipeline.Term))
            return null;

        var plan = request.Action == RangePeerAction.Plan;
        return plan
            ? await PlanAsync(peer, request, leader, pipeline, token).ConfigureAwait(false)
            : await TransferAsync(peer, request, leader, pipeline, token).ConfigureAwait(false);
    }

    private static bool MatchesActivation(RangeDecision reservation, RangeTransferRecord activation, RangeTransferRecord? record)
    {
        // Reject mixed proofs before proposing an activation. An exact retry can refer
        // only to the local activation, never to a position supplied by the caller.
        if (record is not { Step: RangeTransferStep.Seal or RangeTransferStep.Activate })
            return false;

        var proposal = record.Step == RangeTransferStep.Activate ? activation with { Position = record.Position } : activation;
        return RangeHandoffProof.Matches(reservation, proposal, true);
    }

    private static async ValueTask<(RangePeerAction Action, RangeTransferRecord? Record)?> AppendAsync(
        RangePeerFrame request,
        ReplicaGroupCommitter leader,
        ReplicaGroupCommitPipeline pipeline,
        RangeDecision reservation,
        RangeTransferRecord? record,
        Func<bool> current,
        CancellationToken token)
    {
        if (request.Record is { Step: RangeTransferStep.Activate } activation && !MatchesActivation(reservation, activation, record))
            return null;

        // A staged chunk is replayable. Never delay the decision, activation or cleanup behind the data lane.
        var staging = request.Record!.Step == RangeTransferStep.Chunk ? leader.Applier.RangeParticipant as RangeParticipant : null;
        using var stage = staging?.Work.AcquireStage();
        if (staging != null && stage == null)
            return null;

        if (request.Precopy && request.Record.Step == RangeTransferStep.Freeze && record == null &&
            leader.Applier.RangeParticipant is RangeParticipant source)
        {
            await source.PrepareAsync(request.Identity, token).ConfigureAwait(false);
            if (!current())
                return null;
        }

        try
        {
            record = await leader.CommitRangeTransferAsync(request.Record, token, pipeline.Term).ConfigureAwait(false);
        }
        catch (RangeExportLimitException) when (request.Record is { Step: RangeTransferStep.Chunk, Sequence: 0 })
        {
            return (RangePeerAction.StageTooLarge, null);
        }

        return (request.Action, record);
    }

    private async ValueTask<RangePeerFrame?> TransferAsync(
        string peer,
        RangePeerFrame request,
        ReplicaGroupCommitter leader,
        ReplicaGroupCommitPipeline pipeline,
        CancellationToken token)
    {
        if (RangeHandoffProof.Find(_catalog.Current, request.Identity) is not { Released: 0 } reservation)
            return null;

        var record = await RangeHandoffDriver.ReadLocalAsync(leader, request.Group, request.Identity, token).ConfigureAwait(false);
        if (!Current() || (record != null && !RangeHandoffProof.Matches(reservation, record, false)))
            return null;

        ReadOnlyMemory<byte> bytes = default;
        long length = 0;
        var action = request.Action;
        if (request.Action == RangePeerAction.Append)
        {
            var appended = await AppendAsync(request, leader, pipeline, reservation, record, Current, token).ConfigureAwait(false);
            if (appended == null)
                return null;
            (action, record) = appended.Value;
        }
        else if (request.Action == RangePeerAction.Export)
        {
            var exported = await ExportAsync((peer, pipeline.Term), request, leader, reservation, record, Current, token).ConfigureAwait(false);
            if (exported == null)
                return null;
            (action, bytes, length) = exported.Value;
        }

        return Current()
            ? new RangePeerFrame
            {
                Identity = request.Identity,
                Group = request.Group,
                Action = action,
                Record = record,
                Term = pipeline.Term,
                Part = request.Part,
                Bytes = bytes,
                Length = length,
                Session = request.Session,
            }
            : null;

        bool Current()
        {
            return ReferenceEquals(pipeline, leader.RunningPipeline) &&
            leader.Election?.ReadRoute() is { HasAuthority: true } view && view.Term == pipeline.Term &&
            _catalog.IsMetadataVoter(peer) && RangeHandoffProof.Find(_catalog.Current, request.Identity) is { } current &&
            current.Change.SameAs(reservation.Change) && current with { Change = reservation.Change } == reservation;
        }
    }

    private async ValueTask<RangePeerFrame?> PlanAsync(
        string peer,
        RangePeerFrame request,
        ReplicaGroupCommitter leader,
        ReplicaGroupCommitPipeline pipeline,
        CancellationToken token)
    {
        if (leader.Applier.RangeParticipant is not RangeParticipant planner || !CanPlan() ||
            await RangeHandoffDriver.ReadLocalAsync(leader, request.Group, request.Identity, token).ConfigureAwait(false) != null ||
            !CanPlan())
            return null;

        var frontier = await planner.PlanBatchAsync(request.Identity, request.MaximumKeys, request.ByteBudget, token).ConfigureAwait(false);
        return !CanPlan() || await RangeHandoffDriver.ReadLocalAsync(leader, request.Group, request.Identity, token).ConfigureAwait(false) != null ||
            !CanPlan()
                ? null
                : new RangePeerFrame
                {
                    Action = RangePeerAction.Plan,
                    Group = request.Group,
                    Identity = request.Identity,
                    Term = pipeline.Term,
                    MaximumKeys = request.MaximumKeys,
                    ByteBudget = request.ByteBudget,
                    PlannedKeys = frontier.Count,
                    Length = frontier.Bytes,
                    Through = frontier.Through,
                };

        bool CanPlan()
        {
            return ReferenceEquals(pipeline, leader.RunningPipeline) &&
            leader.Election?.ReadRoute() is { HasAuthority: true } view && view.Term == pipeline.Term &&
            _catalog.IsMetadataVoter(peer) && RangeParticipant.Planning.CanPlan(_catalog.Current, request.Identity);
        }
    }

    private async ValueTask<(RangePeerAction Action, ReadOnlyMemory<byte> Bytes, long Length)?> ExportAsync(
        (string Peer, ulong Term) sender,
        RangePeerFrame request,
        ReplicaGroupCommitter leader,
        RangeDecision reservation,
        RangeTransferRecord? record,
        Func<bool> current,
        CancellationToken token)
    {
        if (record == null || request.Record == null || !record.Encode().AsSpan().SequenceEqual(request.Record.Encode()) ||
            reservation.Decision != 0 || leader.Applier.RangeParticipant is not RangeParticipant participant ||
            !leader.Registry.TryGetLog(leader.GroupId, out var sourceLog) || !sourceLog.Idempotency.OutcomesRebuilt)
            return null;

        try
        {
            // A committed freeze may still be ahead of the durable cache journal, especially
            // on an idle group or after election. Re-establish the barrier on the serving leader.
            if (request.Part == 0)
            {
                if (leader.HandoffDurability is not { } durability || leader.Applier.AppliedIndex < record.Position.Index)
                    return null;

                await leader.Applier.FlushAsync(sourceLog, durability, token).ConfigureAwait(false);
                if (!current())
                    return null;
            }

            var part = await _sessions.ReadPartAsync(sender.Peer, request, sender.Term, participant.ExportAsync, token).ConfigureAwait(false);
            if (part == null || !sourceLog.Idempotency.OutcomesRebuilt)
                return null;

            return (request.Action, part.Value.Bytes, part.Value.Length);
        }
        catch (RangeExportLimitException) when (request.Part == 0)
        {
            return (RangePeerAction.ExportTooLarge, default, 0);
        }
    }

    internal sealed class ExportSessions : IDisposable
    {
        internal static readonly TimeSpan IdleTimeout = TimeSpan.FromMinutes(2);
        private readonly TimeProvider _clock;
        private readonly Dictionary<Guid, ExportLease> _exports = [];
        private readonly Lock _leaseLock = new();
        private readonly HashSet<Guid> _reading = [];
        private int _disposed;

        internal ExportSessions(TimeProvider clock)
        {
            _clock = clock;
        }

        public void Dispose()
        {
            lock (_leaseLock)
            {
                _ = Interlocked.Exchange(ref _disposed, 1);
                foreach (var lease in _exports.Values)
                    lease.Dispose();

                _exports.Clear();
            }
        }

        internal async Task<(ReadOnlyMemory<byte> Bytes, long Length)?> ReadPartAsync(
            string peer,
            RangePeerFrame request,
            ulong term,
            Func<RangeTransferRecord, CancellationToken, Task<Stream>> open,
            CancellationToken token)
        {
            if (!TryAcquire(peer, request, term, out var source))
                return null;

            try
            {
                source ??= await open(request.Record!, token).ConfigureAwait(false);
                var length = source.Length;
                var offset = long.CreateChecked(request.Part) * HandoffFields.ImageChunkBytes;
                if (length > long.CreateChecked(int.MaxValue) * HandoffFields.ImageChunkBytes || offset > length || source.Position != offset)
                    return null;

                var bytes = GC.AllocateArray<byte>(int.CreateChecked(Math.Min(HandoffFields.ImageChunkBytes, length - offset)));
                await source.ReadExactlyAsync(bytes, token).ConfigureAwait(false);
                if (source.Position < length)
                {
                    lock (_leaseLock)
                    {
                        var session = request.Session;
                        if (Volatile.Read(ref _disposed) != 0 || _exports.ContainsKey(session))
                            return null;

                        _exports.Add(session, new ExportLease(peer, term, request.Identity, request.Record!.Position, request.Part + 1, source));
                        var lease = _exports[session];
                        lease.Timeout = _clock.CreateTimer(_ => Expire(session, lease), null, IdleTimeout, Timeout.InfiniteTimeSpan);
                        source = null;
                    }
                }

                return (bytes, length);
            }
            finally
            {
                try
                {
                    if (source != null)
                        await source.DisposeAsync().ConfigureAwait(false);
                }
                finally
                {
                    lock (_leaseLock)
                        _ = _reading.Remove(request.Identity.Attempt);
                }
            }
        }

        private bool TryAcquire(string peer, RangePeerFrame request, ulong term, out Stream? source)
        {
            source = null;
            lock (_leaseLock)
            {
                if (Volatile.Read(ref _disposed) != 0 || _reading.Count >= 4 || _reading.Contains(request.Identity.Attempt))
                    return false;

                if (request.Part != 0)
                {
                    if (!_exports.TryGetValue(request.Session, out var item) || !string.Equals(item.Peer, peer, StringComparison.Ordinal) || item.Term != term ||
                        item.Identity != request.Identity || item.Freeze != request.Record!.Position || item.Next != request.Part)
                        return false;

                    _ = _exports.Remove(request.Session);
                    item.Timeout?.Dispose();
                    source = item.Stream;
                }
                else if (_exports.ContainsKey(request.Session))
                {
                    return false;
                }
                else
                {
                    Reclaim(request.Identity.Attempt);
                }

                _ = _reading.Add(request.Identity.Attempt);
                return true;
            }
        }

        private void Reclaim(Guid attempt)
        {
            // Replacement coordinators own the same physical reservation. Reclaim a
            // previous idle session for this attempt before opening a second spool.
            Guid? displaced = null;
            foreach (var (session, existing) in _exports)
            {
                if (existing.Identity.Attempt == attempt)
                {
                    displaced = session;
                    break;
                }

                if (_reading.Count + _exports.Count >= 4)
                    displaced ??= session;
            }

            if (displaced is not null && _exports.Remove(displaced.Value, out var expired))
                expired.Dispose();
        }

        private void Expire(Guid session, ExportLease lease)
        {
            lock (_leaseLock)
            {
                // A queued callback must never close a stream borrowed by a read or a renewed session.
                if (!_exports.TryGetValue(session, out var current) || !ReferenceEquals(current, lease))
                    return;

                _ = _exports.Remove(session);
                lease.Dispose();
            }
        }

        private sealed record ExportLease(string Peer, ulong Term, RangeTransferIdentity Identity, HandoffLogPosition Freeze, int Next, Stream Stream) : IDisposable
        {
            internal ITimer? Timeout { get; set; }

            public void Dispose()
            {
                Timeout?.Dispose();
                Stream.Dispose();
            }
        }
    }
}
