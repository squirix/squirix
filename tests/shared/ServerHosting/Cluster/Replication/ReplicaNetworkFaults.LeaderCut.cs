using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

internal sealed partial class ReplicaNetworkFaults
{
    private readonly Lock _leaderGate = new();

    internal LeaderCut IsolateLeaders(params (string Group, string Node)[] leaders)
    {
        lock (_leaderGate)
        {
            if (_leaderCut != null)
                throw new InvalidOperationException("The previous leader isolation is still active.");

            var cut = new LeaderCut(this, leaders);
            Volatile.Write(ref _leaderCut, cut);
            return cut;
        }
    }

    private void RequireLeaderLink(string from, string to, string group)
    {
        if (Volatile.Read(ref _leaderCut) == null)
            return;

        lock (_leaderGate)
            _leaderCut?.RequireLink(from, to, group);
    }

    /// <summary>One simultaneous group-scoped partition, including replies to calls already in flight.</summary>
    internal sealed class LeaderCut : IDisposable
    {
        private readonly Dictionary<string, (string Node, long Outbound, long Inbound)> _groups;
        private readonly ReplicaNetworkFaults _owner;

        internal LeaderCut(ReplicaNetworkFaults owner, (string Group, string Node)[] leaders)
        {
            _owner = owner;
            _groups = new Dictionary<string, (string Node, long Outbound, long Inbound)>(leaders.Length, StringComparer.Ordinal);
            ArgumentNullException.ThrowIfNull(leaders);
            ArgumentOutOfRangeException.ThrowIfZero(leaders.Length);
            foreach (var (group, node) in leaders)
                _groups.Add(group, (node, 0, 0));
        }

        public void Dispose()
        {
            lock (_owner._leaderGate)
            {
                if (ReferenceEquals(_owner._leaderCut, this))
                    Volatile.Write(ref _owner._leaderCut, null);
            }
        }

        internal (long Outbound, long Inbound) Rejections(string group)
        {
            lock (_owner._leaderGate)
            {
                var (_, outbound, inbound) = _groups[group];
                return (outbound, inbound);
            }
        }

        internal void RequireLink(string from, string to, string group)
        {
            if (!_groups.TryGetValue(group, out var cut) || string.Equals(from, to, StringComparison.Ordinal))
                return;

            if (string.Equals(from, cut.Node, StringComparison.Ordinal))
                cut.Outbound++;
            else if (string.Equals(to, cut.Node, StringComparison.Ordinal))
                cut.Inbound++;
            else
                return;

            _groups[group] = cut;
            throw new IOException("The scheduled replica leader is isolated for this group.");
        }
    }

    private sealed partial class Gateway : IReplicaTransferGateway, IReplicaBootstrapGateway
    {
        public async Task<ReplicaTransferReply> AbortAsync(string nodeId, ReplicaRpcHeader header, string transferId, CancellationToken cancellationToken)
        {
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            var reply = await _transfer.AbortAsync(nodeId, header, transferId, cancellationToken);
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            return reply;
        }

        public async Task<ReplicaTransferReply> BeginAsync(
            string nodeId,
            ReplicaRpcHeader header,
            string transferId,
            ReplicaTransferBaseline baseline,
            CancellationToken cancellationToken)
        {
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            var reply = await _transfer.BeginAsync(nodeId, header, transferId, baseline, cancellationToken);
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            return reply;
        }

        public async Task<ReplicaMemberStatus> GetStatusAsync(string nodeId, ReplicaRpcHeader header, CancellationToken cancellationToken)
        {
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            var reply = await _bootstrap.GetStatusAsync(nodeId, header, cancellationToken);
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            return reply;
        }

        public async Task<ReplicaBootstrapOfferResult> OfferAsync(string nodeId, ReplicaRpcHeader header, CancellationToken cancellationToken)
        {
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            var reply = await _bootstrap.OfferAsync(nodeId, header, cancellationToken);
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            return reply;
        }

        public async Task<ReplicaTransferReply> SendAsync(string nodeId, ReplicaRpcHeader header, ReplicaTransferMessage message, CancellationToken cancellationToken)
        {
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            var reply = await _transfer.SendAsync(nodeId, header, message, cancellationToken);
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            return reply;
        }
    }
}
