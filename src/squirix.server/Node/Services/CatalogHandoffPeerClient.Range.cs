using System;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

internal sealed partial class CatalogHandoffPeerClient
{
    private readonly ParticipantRoutes _routes = new();

    internal static RangeBatchFrontier Planned(RangePeerFrame request, RangePeerFrame reply)
    {
        var invalid = request.Action != RangePeerAction.Plan || !request.IsRequest() || !Matches(request, reply) || reply.Record != null || !reply.Bytes.IsEmpty || reply.Precopy ||
                      reply.MaximumKeys != request.MaximumKeys || reply.ByteBudget != request.ByteBudget || reply.PlannedKeys < 0 || reply.PlannedKeys > request.MaximumKeys ||
                      reply.Length < 0 || reply.Length == 0 != (reply.PlannedKeys == 0) || (reply.PlannedKeys > 1 && reply.Length > request.ByteBudget) ||
                      reply is { Through: not null, PlannedKeys: 0 } || !(request.Identity with { Through = reply.Through }).IsValid();
        return invalid ? throw ServerOpContract.SlotTransferInProgress() : new RangeBatchFrontier(reply.Through, reply.PlannedKeys, reply.Length, reply.Through != null);
    }

    internal static async Task<Stream> ReceiveExportAsync(
        RangeTransferRecord freeze,
        ulong term,
        Func<RangePeerFrame, CancellationToken, Task<RangePeerFrame?>> send,
        CancellationToken token,
        long maximumBytes = long.MaxValue)
    {
        const long maximumParts = int.MaxValue;
        const long maximumExportLength = maximumParts * HandoffFields.ImageChunkBytes;
        var session = Guid.NewGuid();
        var output = RangeParticipantStage.CreateSpill();
        try
        {
            long length = -1;
            var part = 0;
            while (true)
            {
                token.ThrowIfCancellationRequested();
                var request = new RangePeerFrame
                {
                    Action = RangePeerAction.Export,
                    Identity = freeze.Identity,
                    Group = freeze.Group,
                    Record = freeze,
                    Term = term,
                    Part = part,
                    Session = session,
                };
                var reply = await send(request, token).ConfigureAwait(false);
                if (reply == null || !Matches(request, reply) || reply.Record == null || !freeze.Encode().AsSpan().SequenceEqual(reply.Record.Encode()) || reply.Length < 0 ||
                    reply.Length > maximumExportLength || (part != 0 && length != reply.Length) ||
                    reply.Bytes.Length != Math.Min(HandoffFields.ImageChunkBytes, reply.Length - output.Position))
                    throw ServerOpContract.SlotTransferInProgress();

                if (reply.Action == RangePeerAction.ExportTooLarge || reply.Length > maximumBytes)
                    throw new RangeExportLimitException();
                length = reply.Length;
                await output.WriteAsync(reply.Bytes, token).ConfigureAwait(false);
                if (output.Position == length)
                    break;

                part++;
            }

            output.Position = 0;
            return output;
        }
        catch
        {
            await output.DisposeAsync().ConfigureAwait(false);
            throw;
        }
    }

    internal async Task<RangePeerFrame?> ContactRangeAsync(string node, RangePeerFrame request, CancellationToken token)
    {
        using var budget = new CancellationTokenSource(request.Action == RangePeerAction.Export ? ImageBudget : ShortBudget, _clock);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token, budget.Token);
        try
        {
            RangePeerFrame? reply;
            if (string.Equals(node, _self, StringComparison.Ordinal))
            {
                reply = await _local.ExecuteRangeAsync(node, request, attempt.Token).ConfigureAwait(false);
            }
            else
            {
                using var channel = _peers.LeaseChannel(node, attempt.Token);
                reply = await channel.Client.SendAsync(PeerOperation.RangeHandoff, request, RangePeerFrame.Parser, channel.Token).ConfigureAwait(false);
            }

            return reply != null && Matches(request, reply) ? reply : null;
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition or FrameStatus.DeadlineExceeded)
        {
            return null;
        }
        catch (ServerCallException error) when (error.StatusCode == FrameStatus.ResourceExhausted && string.Equals(
                                                    error.FindTrailer(StaleOwnerMarkers.ErrorCodeMetadataKey),
                                                    SquirixErrorMapper.ToPublicCode(SquirixErrorCode.TooManyRequests),
                                                    StringComparison.Ordinal))
        {
            // The participant is waiting for its local apply backlog. The worker retries the same durable attempt.
            token.ThrowIfCancellationRequested();
            return null;
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested && !token.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception error) when (error is IOException or SocketException)
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
    }

    internal RangeHandoffDriver.Peers RangePeers(CatalogHostState catalog, ReplicaGroupCommitters committers, RangeReservationLoad? load) => new(
        async (group, id, token) =>
        {
            var (node, frame) = await DiscoverAsync(catalog, group, id, token).ConfigureAwait(false);
            _routes.Observe(node, frame);
            return frame.Record;
        },
        (command, precopy, token) => AppendRangeAsync(catalog, command, precopy, token),
        (command, token) =>
        {
            if (committers.FindAuthorized(CatalogLogCommand.GroupId) is not { } leader)
                throw ServerOpContract.SlotTransferInProgress();

            if (command.Range is not { Action: RangeCatalogAction.Reserve, Change: { IsTransfer: true } change } reservation)
                return leader.CommitCatalogAsync(command, token);

            var state = catalog.Current;
            return state != null && state.Revision == reservation.ExpectedRevision && leader.Tenure is { Authorized: true } tenure && load != null
                ? leader.CommitCatalogAsync(command, load.Fence(state, tenure, change.Plan), token)
                : throw ServerOpContract.SlotTransferInProgress();
        },
        async (freeze, token) =>
        {
            var leader = await LocateAsync(catalog, freeze.Group, freeze.Identity, token).ConfigureAwait(false);
            if (leader.Frame.Record == null || !freeze.Encode().AsSpan().SequenceEqual(leader.Frame.Record.Encode()))
                throw ServerOpContract.SlotTransferInProgress();

            if (catalog.Current is not { } state)
                throw ServerOpContract.SlotTransferInProgress();

            var limit = state.Ranges?.Metadata.Budget?.TransferBytes(state, freeze.Group, freeze.Identity.Target) ?? 0;
            return await ReceiveExportAsync(freeze, leader.Frame.Term, (request, ct) => ContactRangeAsync(leader.Node, request, ct), token, limit).ConfigureAwait(false);
        })
    {
        GrantAsync = (proof, token) => AdvanceGrantAsync(catalog, proof, token),
        CanReserve = (state, plan) => catalog.Current?.Revision == state.Revision && committers.FindAuthorized(CatalogLogCommand.GroupId)?.Tenure is { Authorized: true } tenure &&
                                      load?.Allows(state, tenure.Term, plan) == true,
        GeometryAsync = (proof, token) => AdvanceGeometryAsync(catalog, proof, token),
        RetirementAsync = (group, revision, token) => ProveRetirementAsync(catalog, group, revision, token),
        PlanAsync = async (id, maximumKeys, byteBudget, token) =>
        {
            var request = new RangePeerFrame
            {
                Action = RangePeerAction.Plan,
                Group = id.Parent.Owner,
                Identity = id,
                MaximumKeys = maximumKeys,
                ByteBudget = byteBudget,
            };
            var leader = await DiscoverAsync(catalog, request.Group, id, token, request).ConfigureAwait(false);
            return Planned(request, leader.Frame);
        },
    };

    private static bool Matches(RangePeerFrame request, RangePeerFrame reply) => reply.Term != 0 && (request.Term == 0 || reply.Term == request.Term) &&
                                                                                 reply.Group == request.Group && reply.Identity == request.Identity &&
                                                                                 (reply.Action == request.Action ||
                                                                                  (request.Action == RangePeerAction.Append && reply.Action == RangePeerAction.StageTooLarge &&
                                                                                   request.Record is { Step: RangeTransferStep.Chunk, Sequence: 0 } && reply.Record == null &&
                                                                                   reply.Bytes.IsEmpty && reply is { Length: 0, Precopy: false }) ||
                                                                                  (request.Action == RangePeerAction.Export && reply.Action == RangePeerAction.ExportTooLarge &&
                                                                                   request.Part == 0 && reply.Bytes.IsEmpty && reply is { Length: 0, Precopy: false })) &&
                                                                                 reply.Part == request.Part && reply.Session == request.Session && (reply.Record == null ||
                                                                                     (reply.Record.Identity == request.Identity && reply.Record.Group == request.Group &&
                                                                                      reply.Record.Position.Term <= reply.Term && (request.Action != RangePeerAction.Append ||
                                                                                          reply.Record.Position.Term == reply.Term)));

    private async Task<RangeTransferRecord> AppendRangeAsync(CatalogHostState catalog, RangeTransferRecord command, bool precopy, CancellationToken token)
    {
        var leader = await LocateAsync(catalog, command.Group, command.Identity, token).ConfigureAwait(false);
        var request = new RangePeerFrame
        {
            Action = RangePeerAction.Append,
            Group = command.Group,
            Identity = command.Identity,
            Record = command,
            Term = leader.Frame.Term,
            Precopy = precopy,
        };
        var receipt = await ContactRangeAsync(leader.Node, request, token).ConfigureAwait(false);
        return receipt switch
        {
            { Action: RangePeerAction.StageTooLarge } => throw new RangeExportLimitException(),
            { Record: { } record } => record,
            _ => throw ServerOpContract.CommitOutcomeUnknown(),
        };
    }

    private Task<(string Node, RangePeerFrame Frame)> LocateAsync(CatalogHostState catalog, Guid group, RangeTransferIdentity id, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var state = catalog.Current;
        var route = _routes.Find(group, id);
        var current = route != null && RangeHandoffProof.Find(state, id) is { Released: 0 } &&
                      state?.Groups?.FindPlacement(group) is { } placement && placement.EffectiveVoters.AsSpan().Contains(route.Node);
        return current ? Task.FromResult((route!.Node, route.Frame)) : DiscoverAsync(catalog, group, id, token);
    }

    private async Task<(string Node, RangePeerFrame Frame)> DiscoverAsync(
        CatalogHostState catalog,
        Guid group,
        RangeTransferIdentity identity,
        CancellationToken token,
        RangePeerFrame? plan = null)
    {
        var state = catalog.Current;
        if ((plan == null ? RangeHandoffProof.Find(state, identity) is not { Released: 0 } : !plan.IsRequest() || !RangeParticipant.Planning.CanPlan(state, identity)) ||
            state?.Groups?.FindPlacement(group) is not { } placement)
            throw ServerOpContract.SlotTransferInProgress();

        var request = plan ?? new RangePeerFrame { Action = RangePeerAction.Read, Group = group, Identity = identity };
        string? contacted = null;
        if (_leaders.TryGetLeader(placement.StorageId, out var hint) && placement.EffectiveVoters.AsSpan().Contains(hint.NodeId))
        {
            contacted = hint.NodeId;
            if (await ContactRangeAsync(contacted, request, token).ConfigureAwait(false) is { } first)
                return (contacted, first);
        }

        foreach (var voter in placement.EffectiveVoters)
        {
            if (!string.Equals(voter, contacted, StringComparison.Ordinal) && await ContactRangeAsync(voter, request, token).ConfigureAwait(false) is { } reply)
                return (voter, reply);
        }

        throw ServerOpContract.SlotTransferInProgress();
    }

    /// <summary>
    /// Reuse only the destination of the preceding quorum read. Every step starts with fresh reads,
    /// and the recipient checks its term, reservation and quorum again before appending or exporting.
    /// Concurrent attempts may evict a hint, in which case discovery runs normally.
    /// </summary>
    internal sealed class ParticipantRoutes
    {
        private Route? _source;
        private Route? _target;

        internal Route? Find(Guid group, RangeTransferIdentity identity)
        {
            var route = group == identity.Target ? Volatile.Read(ref _target) : Volatile.Read(ref _source);
            return route?.Frame.Group == group && route.Frame.Identity == identity ? route : null;
        }

        internal void Observe(string node, RangePeerFrame frame)
        {
            var route = new Route(node, frame);
            if (frame.Group == frame.Identity.Target)
                Volatile.Write(ref _target, route);
            else
                Volatile.Write(ref _source, route);
        }

        internal sealed record Route(string Node, RangePeerFrame Frame);
    }
}
