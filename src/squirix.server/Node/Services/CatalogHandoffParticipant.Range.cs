using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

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

        if (request.Action == RangePeerAction.Plan)
        {
            if (leader.Applier.RangeParticipant is not RangeParticipant planner || !CanPlan() ||
                await RangeHandoffDriver.ReadLocalAsync(leader, request.Group, request.Identity, token).ConfigureAwait(false) != null ||
                !CanPlan())
                return null;

            var frontier = await planner.PlanBatchAsync(request.Identity, request.MaximumKeys, request.ByteBudget, token).ConfigureAwait(false);
            if (!CanPlan() || await RangeHandoffDriver.ReadLocalAsync(leader, request.Group, request.Identity, token).ConfigureAwait(false) != null ||
                !CanPlan())
                return null;

            return new RangePeerFrame
            {
                Action = RangePeerAction.Plan, Group = request.Group, Identity = request.Identity, Term = pipeline.Term,
                MaximumKeys = request.MaximumKeys, ByteBudget = request.ByteBudget,
                PlannedKeys = frontier.Count, Length = frontier.Bytes, Through = frontier.Through,
            };

            bool CanPlan() => ReferenceEquals(pipeline, leader.RunningPipeline) &&
                leader.Election?.ReadRoute() is { HasAuthority: true } view && view.Term == pipeline.Term &&
                _catalog.IsMetadataVoter(peer) && RangeParticipant.CanPlan(_catalog.Current, request.Identity);
        }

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
            // Reject mixed proofs before proposing an activation. An exact retry can refer
            // only to the local activation, never to a position supplied by the caller.
            if (request.Record is { Step: RangeTransferStep.Activate } activation)
            {
                if (record is not { Step: RangeTransferStep.Seal or RangeTransferStep.Activate })
                    return null;

                var proposal = record.Step == RangeTransferStep.Activate ? activation with { Position = record.Position } : activation;
                if (!RangeHandoffProof.Matches(reservation, proposal, true))
                    return null;
            }

            // A staged chunk is replayable. Never delay the decision, activation or cleanup behind the data lane.
            var staging = request.Record!.Step == RangeTransferStep.Chunk ? leader.Applier.RangeParticipant as RangeParticipant : null;
            using var stage = staging?.Work.TryStage();
            if (staging != null && stage == null)
                return null;

            if (request.Precopy && request.Record!.Step == RangeTransferStep.Freeze && record == null &&
                leader.Applier.RangeParticipant is RangeParticipant source)
            {
                await source.PrepareAsync(request.Identity, token).ConfigureAwait(false);
                if (!Current())
                    return null;
            }

            try
            {
                record = await leader.CommitRangeTransferAsync(request.Record!, token, pipeline.Term).ConfigureAwait(false);
            }
            catch (RangeExportLimitException) when (request.Record is { Step: RangeTransferStep.Chunk, Sequence: 0 })
            {
                action = RangePeerAction.StageTooLarge;
                record = null;
            }
        }
        else if (request.Action == RangePeerAction.Export)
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
                    if (!Current())
                        return null;
                }

                var part = await _sessions.ReadPartAsync(peer, request, pipeline.Term, participant.ExportAsync, token).ConfigureAwait(false);
                if (part == null || !sourceLog.Idempotency.OutcomesRebuilt)
                    return null;

                (bytes, length) = part.Value;
            }
            catch (RangeExportLimitException) when (request.Part == 0)
            {
                action = RangePeerAction.ExportTooLarge;
            }
        }

        return Current() ? new RangePeerFrame
        {
            Identity = request.Identity, Group = request.Group, Action = action,
            Record = record, Term = pipeline.Term, Part = request.Part, Bytes = bytes, Length = length, Session = request.Session,
        } : null;

        bool Current() => ReferenceEquals(pipeline, leader.RunningPipeline) &&
            leader.Election?.ReadRoute() is { HasAuthority: true } view && view.Term == pipeline.Term &&
            _catalog.IsMetadataVoter(peer) && RangeHandoffProof.Find(_catalog.Current, request.Identity) is { } current &&
            current.Change.SameAs(reservation.Change) && (current with { Change = reservation.Change }) == reservation;
    }

    internal sealed class ExportSessions : IDisposable
    {
        internal static readonly TimeSpan IdleTimeout = TimeSpan.FromMinutes(2);
        private readonly TimeProvider _clock;
        private readonly Dictionary<Guid, ExportLease> _exports = [];
        private readonly Lock _leaseLock = new();
        private readonly HashSet<Guid> _reading = [];
        private bool _disposed;

        internal ExportSessions(TimeProvider clock)
        {
            _clock = clock;
        }

        public void Dispose()
        {
            lock (_leaseLock)
            {
                _disposed = true;
                foreach (var lease in _exports.Values)
                    lease.Dispose();

                _exports.Clear();
            }
        }

        internal async Task<(ReadOnlyMemory<byte> Bytes, long Length)?> ReadPartAsync(string peer, RangePeerFrame request,
            ulong term, Func<RangeTransferRecord, CancellationToken, Task<Stream>> open, CancellationToken token)
        {
            Stream? source = null;
            lock (_leaseLock)
            {
                if (_disposed || _reading.Count >= 4 || _reading.Contains(request.Identity.Attempt))
                    return null;

                if (request.Part != 0)
                {
                    if (!_exports.TryGetValue(request.Session, out var item) || item.Peer != peer || item.Term != term ||
                        item.Identity != request.Identity || item.Freeze != request.Record!.Position || item.Next != request.Part)
                        return null;

                    _ = _exports.Remove(request.Session);
                    item.Timeout?.Dispose();
                    source = item.Stream;
                }
                else if (_exports.ContainsKey(request.Session))
                {
                    return null;
                }
                else
                {
                    // Replacement coordinators own the same physical reservation. Reclaim a
                    // previous idle session for this attempt before opening a second spool.
                    Guid? displaced = null;
                    foreach (var (session, existing) in _exports)
                    {
                        if (existing.Identity.Attempt == request.Identity.Attempt)
                        {
                            displaced = session;
                            break;
                        }

                        if (_reading.Count + _exports.Count >= 4)
                            displaced ??= session;
                    }

                    if (displaced.HasValue && _exports.Remove(displaced.Value, out var expired))
                        expired.Dispose();
                }

                _ = _reading.Add(request.Identity.Attempt);
            }

            try
            {
                source ??= await open(request.Record!, token).ConfigureAwait(false);
                long length = source.Length;
                long offset = (long)request.Part * HandoffFields.ImageChunkBytes;
                if (length > (long)int.MaxValue * HandoffFields.ImageChunkBytes || offset > length || source.Position != offset)
                    return null;

                var bytes = new byte[(int)Math.Min(HandoffFields.ImageChunkBytes, length - offset)];
                await source.ReadExactlyAsync(bytes, token).ConfigureAwait(false);
                if (source.Position < length)
                {
                    lock (_leaseLock)
                    {
                        var lease = new ExportLease(peer, term, request.Identity, request.Record!.Position, request.Part + 1, source);
                        if (_disposed || !_exports.TryAdd(request.Session, lease))
                            return null;

                        var session = request.Session;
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
