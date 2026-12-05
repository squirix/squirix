using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Controls metadata voting and appends while leaving other groups on the ordinary peer transport.</summary>
internal sealed class MetadataNetwork
{
    private Link? _link;

    internal Action<TestServiceCollection> Bind(string from, Action<TestServiceCollection>? configure = null) => services =>
    {
        _ = services.AddSingleton(sp => new Gateway(sp.Require<ReplicaRpcGateway>(), from, this));
        _ = services.RemoveAll<IReplicaRpcGateway>().AddSingleton<IReplicaRpcGateway>(static sp => sp.Require<Gateway>());
        _ = services.RemoveAll<IReplicaVoteGateway>().AddSingleton<IReplicaVoteGateway>(static sp => sp.Require<Gateway>());
        configure?.Invoke(services);
    };

    internal void Isolate() => Volatile.Write(ref _link, new Link(string.Empty, string.Empty));

    internal void Heal() => Volatile.Write(ref _link, null);

    internal Link Connect(string left, string right)
    {
        var current = new Link(left, right);
        Volatile.Write(ref _link, current);
        return current;
    }

    internal void ObservePreVote(string from, string to, in ReplicaRpcHeader header)
    {
        var current = Volatile.Read(ref _link);
        if (string.Equals(header.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal) && current?.Includes(from) == true)
            current.Observe(from, to);
    }

    private void RequireLink(string from, string to, in ReplicaRpcHeader header)
    {
        if (string.Equals(header.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal) &&
            Volatile.Read(ref _link)?.Contains(from, to) == false)
            throw new IOException("The scheduled metadata link is partitioned.");
    }

    internal sealed record Link(string Left, string Right)
    {
        private readonly HashSet<(string From, string To)> _attempts = [];
        private readonly Lock _gate = new();

        internal TaskCompletionSource Ballots { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal bool Includes(string node) => string.Equals(Left, node, StringComparison.Ordinal) || string.Equals(Right, node, StringComparison.Ordinal);

        internal void Observe(string from, string to)
        {
            lock (_gate)
            {
                if (!_attempts.Add((from, to)))
                    _ = Ballots.TrySetResult();
            }
        }

        internal bool Contains(string from, string to) =>
            (string.Equals(Left, from, StringComparison.Ordinal) && string.Equals(Right, to, StringComparison.Ordinal)) ||
            (string.Equals(Left, to, StringComparison.Ordinal) && string.Equals(Right, from, StringComparison.Ordinal));
    }

    private sealed class Gateway : IReplicaRpcGateway, IReplicaVoteGateway
    {
        private readonly ReplicaRpcGateway _inner;
        private readonly string _from;
        private readonly MetadataNetwork _limits;

        internal Gateway(ReplicaRpcGateway inner, string from, MetadataNetwork limits)
        {
            _inner = inner;
            _from = from;
            _limits = limits;
        }

        public async Task<FollowerLogAppendResult> AppendEntriesAsync(string nodeId, ReplicaRpcHeader header, FollowerBatch batch, CancellationToken cancellationToken)
        {
            _limits.RequireLink(_from, nodeId, in header);
            var reply = await _inner.AppendEntriesAsync(nodeId, header, batch, cancellationToken);
            _limits.RequireLink(_from, nodeId, in header);
            return reply;
        }

        public async Task<FollowerLogVoteResult> AskVoteAsync(
            bool preVote,
            string nodeId,
            ReplicaRpcHeader header,
            (ulong Index, ulong Term) last,
            (TimeSpan Timeout, TimeProvider Clock) replyBudget,
            CancellationToken cancellationToken)
        {
            if (preVote)
                _limits.ObservePreVote(_from, nodeId, in header);

            _limits.RequireLink(_from, nodeId, in header);
            var reply = await _inner.AskVoteAsync(preVote, nodeId, header, last, replyBudget, cancellationToken);
            _limits.RequireLink(_from, nodeId, in header);
            return reply;
        }

        public Task SendTransferAsync(string target, ReplicaRpcHeader header, CancellationToken cancellationToken)
        {
            _limits.RequireLink(_from, target, in header);
            return _inner.SendTransferAsync(target, header, cancellationToken);
        }

        public async Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken)
        {
            _limits.ObservePreVote(_from, nodeId, in header);
            _limits.RequireLink(_from, nodeId, in header);
            var reply = await _inner.PreVoteAsync(nodeId, header, lastLogIndex, lastLogTerm, cancellationToken);
            _limits.RequireLink(_from, nodeId, in header);
            return reply;
        }

        public async Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken)
        {
            _limits.RequireLink(_from, nodeId, in header);
            var reply = await _inner.RequestVoteAsync(nodeId, header, lastLogIndex, lastLogTerm, cancellationToken);
            _limits.RequireLink(_from, nodeId, in header);
            return reply;
        }
    }
}
