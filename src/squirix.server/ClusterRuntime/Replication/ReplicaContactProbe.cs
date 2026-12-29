using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Probes a busy follower without contributing to replication, read index, expiry or election eligibility.</summary>
[Immutable]
internal sealed class ReplicaContactProbe
{
    private readonly IReplicaHeartbeatGateway _gateway;
    private readonly ReplicaGroupState _state;
    private readonly ReplicaVotingRecord _voting;

    internal ReplicaContactProbe(IReplicaHeartbeatGateway gateway, ReplicaGroupState state, ReplicaVotingRecord voting)
    {
        _gateway = gateway;
        _state = state;
        _voting = voting;
    }

    internal async Task SendAsync(string nodeId, int slot, ReplicaRpcHeader header, CancellationToken stopping)
    {
        var clock = _state.Clock;
        var budget = _state.Options.HeartbeatInterval;
        var start = clock.GetTimestamp();
        using var timeout = new CancellationTokenSource(budget, clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(timeout.Token, stopping);
        var term = await _gateway.HeartbeatAsync(nodeId, header, linked.Token).ConfigureAwait(false);
        if (term > header.Term)
            _state.ObserveHigherTerm(term);
        else if (term == header.Term && term != 0 && !linked.IsCancellationRequested && clock.GetElapsedTime(start) < budget)
            _ = _state.RecordFollowerContact(slot, term, header.Term, _voting);
    }
}
