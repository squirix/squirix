using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Reads one immutable sample per placement host. No request refreshes counters or advances Raft.</summary>
internal sealed class RangeObservationExchange : IRangeObservationPeer
{
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupRegistry _registry;
    private readonly RangeTelemetry _telemetry;
    private readonly IServerClientPool _peers;
    private readonly TimeProvider _clock;
    private int _collecting;
    private int _encoding;

    internal RangeObservationExchange(CatalogHostState catalog, ReplicaGroupRegistry registry, RangeTelemetry telemetry,
        IServerClientPool peers, TimeProvider clock)
    {
        _catalog = catalog;
        _registry = registry;
        _telemetry = telemetry;
        _peers = peers;
        _clock = clock;
        Reservations = new RangeReservationLoad(clock);
    }

    internal RangeReservationLoad Reservations { get; }

    public RangeObservationFrame? Observe(string peer, RangeObservationFrame request, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (!request.Payload.IsEmpty || Interlocked.Exchange(ref _encoding, 1) != 0)
            return null;

        try
        {
            var scope = request.Scope;
            var self = _catalog.LocalNodeId;
            if (_catalog.Current is not { } state || !Matches(state, self, peer, scope) ||
                !_catalog.IsMetadataVoter(peer) || !Coordinator(peer, scope.Term) ||
                _telemetry.Latest is not { } sample || sample.Node != self || sample.Cluster != scope.Cluster ||
                sample.Revision != scope.Revision || sample.MapRevision != scope.MapRevision || !Live(sample))
                return null;

            var payload = RangeObservationCodec.Pack(sample, _clock);
            token.ThrowIfCancellationRequested();
            return Current(state) && Coordinator(peer, scope.Term) && Live(sample)
                ? new RangeObservationFrame { Scope = scope, Payload = payload } : null;
        }
        catch (Exception error) when (error is InvalidDataException or OverflowException or KeyNotFoundException or ArgumentException)
        {
            return null;
        }
        finally
        {
            Volatile.Write(ref _encoding, 0);
        }
    }

    internal async Task<RangeObservation[]?> CollectAsync(CatalogCheckpoint state, ulong coordinatorTerm, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var self = _catalog.LocalNodeId;
        if (state.Ranges is not { Metadata.Budget: { } budget, Revision: > 0 } ranges ||
            state.Membership?.FindNode(self) is not { } coordinator || !_catalog.IsMetadataVoter(self) ||
            !Current(state) || !Coordinator(self, coordinatorTerm) || budget.Hosts.IsDefaultOrEmpty ||
            budget.Hosts.Length > 1024 || Interlocked.Exchange(ref _collecting, 1) != 0)
            return null;

        try
        {
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(3), _clock);
            using var call = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token, token);
            var samples = new RangeObservation[budget.Hosts.Length];
            int remaining = 32 * 1024 * 1024;
            for (int i = 0; i < samples.Length; i++)
            {
                call.Token.ThrowIfCancellationRequested();
                var host = budget.Hosts[i];
                var scope = new RangeObservationScope(state.ClusterId, state.Revision, ranges.Revision, coordinator.Incarnation,
                    coordinatorTerm, host.Incarnation, Guid.NewGuid());
                if (!Current(state) || !Coordinator(self, coordinatorTerm) || !Matches(state, host.NodeId, self, scope))
                    return null;

                var request = new RangeObservationFrame { Scope = scope };
                long sent = _clock.GetTimestamp();
                RangeObservationFrame? response;
                if (host.NodeId == self)
                    response = Observe(self, request, call.Token);
                else
                {
                    using var channel = _peers.LeaseChannel(host.NodeId, call.Token);
                    response = await channel.Client.SendAsync(PeerOperation.RangeObservation, request,
                        RangeObservationFrame.Parser, channel.Token).ConfigureAwait(false);
                }

                if (response == null || response.Scope != scope || response.Payload.IsEmpty || response.Payload.Length > remaining)
                    return null;
                remaining -= response.Payload.Length;
                samples[i] = RangeObservationCodec.Unpack(response, host.NodeId, _clock, sent);
            }

            call.Token.ThrowIfCancellationRequested();
            if (!RangeObservationSet.Valid(state, samples, _clock) || !Current(state) || !Coordinator(self, coordinatorTerm))
                return null;
            Array.Sort(samples, static (a, b) => string.CompareOrdinal(a.Node, b.Node));
            return samples;
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception error) when (error is IOException or SocketException or ServerCallException or InvalidDataException or
            OverflowException or KeyNotFoundException or ArgumentException or ObjectDisposedException)
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
        finally
        {
            Volatile.Write(ref _collecting, 0);
        }
    }

    internal static bool Matches(CatalogCheckpoint state, string node, string peer, RangeObservationScope scope)
    {
        if (scope.Term == 0 || scope.Request == Guid.Empty || state.ClusterId != scope.Cluster ||
            state.Revision != scope.Revision || state.Ranges is not { Metadata.Budget: { } budget } ranges ||
            ranges.Revision != scope.MapRevision || state.Membership is not { } membership ||
            membership.FindNode(node)?.Incarnation != scope.Host || membership.FindNode(peer)?.Incarnation != scope.Coordinator ||
            state.MetadataVoting is { } voters && !voters.CanVote(peer))
            return false;
        foreach (var host in budget.Hosts)
        {
            if (host.NodeId == node)
                return host.Incarnation == scope.Host;
        }
        return false;
    }

    private bool Current(CatalogCheckpoint snapshot) =>
        _catalog.Current is { } current && current.ClusterId == snapshot.ClusterId &&
        current.Revision == snapshot.Revision && current.Ranges?.Revision == snapshot.Ranges?.Revision;

    private bool Coordinator(string peer, ulong term)
    {
        if (!_registry.TryGetState(CatalogLogCommand.GroupId, out var election))
            return peer != _catalog.LocalNodeId && !_catalog.IsMetadataVoter(_catalog.LocalNodeId);
        return CurrentLeader(CatalogLogCommand.GroupId, election, peer, term, false);
    }

    private bool Live(RangeObservation sample)
    {
        foreach (var group in sample.Resources.Groups)
        {
            var id = group.GroupId.ToString("N");
            if (!_registry.TryGetState(id, out var election) || group.LeaderId == null ||
                !CurrentLeader(id, election, group.LeaderId, group.Term, true))
                return false;
        }
        return true;
    }

    private bool CurrentLeader(string id, ReplicaGroupState election, string leader, ulong term, bool data)
    {
        var view = election.ReadRoute();
        var status = election.ObserveStatus();
        if (status.HasAuthority != view.HasAuthority || status.ObservedTerm > term ||
            !MatchesLeader(view, _catalog.LocalNodeId, leader, term, status.HasMajorityContact))
            return false;
        return !data || !view.HasAuthority || _registry.EligibilityFor(id).AllCanCountInWriteQuorum();
    }

    internal static bool MatchesLeader(GroupLeaderView view, string self, string leader, ulong term, bool contact)
    {
        if (!view.Served || view.LedWithoutAuthority || view.Term != term || term == 0 || view.HighestObservedTerm > term || !contact)
            return false;
        return leader == self ? view.HasAuthority :
            !view.HasAuthority && view.HasLeader && view.Known.Term == term && view.Known.NodeId == leader;
    }
}
