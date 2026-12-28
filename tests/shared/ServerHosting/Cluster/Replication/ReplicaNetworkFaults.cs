using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>Controls selected raft links while leaving unrelated groups on the ordinary peer transport.</summary>
internal sealed partial class ReplicaNetworkFaults
{
    private readonly Lock _roundGate = new();
    private CandidateGate? _candidate;
    private DataCut? _dataCut;
    private HeldReplies? _held;
    private LeaderCut? _leaderCut;
    private Link? _link;
    private MajorityCut? _majority;
    private HeldAppend? _pendingAppend;

    internal bool IncludeTransferLinks { get; init; }

    internal PartitionBallots? Recovery { get; set; }

    internal void AdmitOnlyCandidate(string group, string node) => Volatile.Write(ref _candidate, new CandidateGate(group, node));

    internal HeldReplies Arm(string leader, (string Group, ulong Term) source, (string Group, ulong Term) target, int replicas, Func<(Task Source, Task Target)> startReads)
    {
        var required = replicas / 2;
        var held = new HeldReplies(leader, new HeldReply(source.Group, source.Term, required), new HeldReply(target.Group, target.Term, required));
        lock (_roundGate)
        {
            // Read-index confirmation starts synchronously. An append already on the wire cannot be counted as a held probe.
            Volatile.Write(ref _held, held);
            held.Confirmations = startReads();
        }

        return held;
    }

    internal Action<TestServiceCollection> Bind(string from, Action<TestServiceCollection>? configure = null) => services =>
    {
        _ = services.AddSingleton(sp => new Gateway(sp.Require<ReplicaRpcGateway>(), sp.Require<IServerClientPool>(), from, this));
        _ = services.RemoveAll<IReplicaRpcGateway>().AddSingleton<IReplicaRpcGateway>(static sp => sp.Require<Gateway>());
        _ = services.RemoveAll<IReplicaVoteGateway>().AddSingleton<IReplicaVoteGateway>(static sp => sp.Require<Gateway>());
        if (IncludeTransferLinks)
        {
            _ = services.RemoveAll<IReplicaTransferGateway>().AddSingleton<IReplicaTransferGateway>(static sp => sp.Require<Gateway>());
            _ = services.RemoveAll<IReplicaBootstrapGateway>().AddSingleton<IReplicaBootstrapGateway>(static sp => sp.Require<Gateway>());
        }

        configure?.Invoke(services);
    };

    internal Link Connect(string left, string right)
    {
        var current = new Link(left, right);
        Volatile.Write(ref _link, current);
        return current;
    }

    internal void CutDataVoters(string group, string first, string second) => Volatile.Write(ref _dataCut, new DataCut(group, new Link(first, second)));

    internal void Heal() => Volatile.Write(ref _link, null);

    internal HeldAppend HoldAppend(string? leader, string group, string operation, string? learner = null)
    {
        var pending = new HeldAppend(leader, group, operation, learner);
        Volatile.Write(ref _pendingAppend, pending);
        return pending;
    }

    internal void Isolate() => Volatile.Write(ref _link, new Link(string.Empty, string.Empty));

    internal void IsolateDataGroup(string group) => Volatile.Write(ref _dataCut, new DataCut(group, null));

    internal void ObservePreVote(string from, string to, in ReplicaRpcHeader header)
    {
        var cut = Volatile.Read(ref _majority);
        if (cut != null && string.Equals(header.GroupId, cut.Group, StringComparison.Ordinal) && cut.Allows(header.GroupId, from, to))
            cut.Witness.Observe(from, to);

        var current = Volatile.Read(ref _link);
        if (string.Equals(header.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal) && current?.Includes(from) == true)
            current.Observe(from, to);
    }

    internal void RestoreCandidates() => Volatile.Write(ref _candidate, null);

    internal void RestoreDataVoters() => Volatile.Write(ref _dataCut, null);

    private HeldReplies? CaptureRound()
    {
        lock (_roundGate)
            return _held;
    }

    private void RequireCampaign(string from, string group)
    {
        if (Volatile.Read(ref _candidate) is { } gate && string.Equals(gate.Group, group, StringComparison.Ordinal) && !string.Equals(gate.Node, from, StringComparison.Ordinal))
            throw new IOException("That fixture candidate's ballots are paused during authority setup.");
    }

    private void RequireLink(string from, string to, in ReplicaRpcHeader header)
    {
        RequireLeaderLink(from, to, header.GroupId);
        if (Volatile.Read(ref _majority) is { } cut && !cut.Allows(header.GroupId, from, to))
            throw new IOException("Only one side of the joint configuration can communicate.");
        if ((string.Equals(header.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal) && Volatile.Read(ref _link)?.Contains(from, to) == false) ||
            (Volatile.Read(ref _dataCut) is { } data && string.Equals(data.Group, header.GroupId, StringComparison.Ordinal) && data.Pair?.Contains(from, to) != false) ||
            Volatile.Read(ref _held)?.Cuts(from, to, header.GroupId) == true || Volatile.Read(ref _pendingAppend)?.Cuts(from, to, header.GroupId) == true)
            throw new IOException("The scheduled replica link is partitioned.");
    }

    internal sealed record Link(string Left, string Right)
    {
        private readonly HashSet<(string From, string To)> _attempts = [];
        private readonly Lock _gate = new();

        internal TaskCompletionSource Ballots { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal bool Contains(string from, string to) => (string.Equals(Left, from, StringComparison.Ordinal) && string.Equals(Right, to, StringComparison.Ordinal)) ||
                                                          (string.Equals(Left, to, StringComparison.Ordinal) && string.Equals(Right, from, StringComparison.Ordinal));

        internal bool Includes(string node) => string.Equals(Left, node, StringComparison.Ordinal) || string.Equals(Right, node, StringComparison.Ordinal);

        internal void Observe(string from, string to)
        {
            lock (_gate)
            {
                if (!_attempts.Add((from, to)))
                    _ = Ballots.TrySetResult();
            }
        }
    }

    private sealed record CandidateGate(string Group, string Node);

    private sealed record DataCut(string Group, Link? Pair);

    internal sealed class HeldAppend : IDisposable
    {
        private readonly string _group;
        private readonly TaskCompletionSource<FollowerLogEntry> _intercepted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly string? _leader;
        private readonly string? _learner;
        private readonly TaskCompletionSource? _learnerReplies;
        private readonly string _operation;
        private readonly TaskCompletionSource<FollowerLogAppendResult?> _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _isolated;
        private ReusedPosition? _replacement;

        internal HeldAppend(string? leader, string group, string operation, string? learner)
        {
            _leader = leader;
            _group = group;
            _operation = operation;
            _learner = learner;
            if (learner != null)
                _learnerReplies = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        }

        public void Dispose()
        {
            Volatile.Write(ref _isolated, 0);
            ResumeLearnerReplies();
            Release();
        }

        internal bool Cuts(string from, string to, string group) => Volatile.Read(ref _isolated) != 0 && Same(_group, group) && (Same(_leader, from) || Same(_leader, to));

        internal void DeliveryObserved() => _ = Volatile.Read(ref _replacement)?.Delivered.TrySetResult();

        internal void Heal() => Volatile.Write(ref _isolated, 0);

        internal void Isolate() => Volatile.Write(ref _isolated, 1);

        internal void ObserveReply(string group, in FollowerBatch batch, in FollowerLogAppendResult result)
        {
            if (Same(_group, group))
                Volatile.Read(ref _replacement)?.Observe(in batch, in result);
        }

        internal void Release() => _ = _release.TrySetResult(null);

        internal void ResumeLearnerReplies() => _ = _learnerReplies?.TrySetResult();

        internal void ReturnReplacement(in FollowerLogAppendResult result) => _release.SetResult(result);

        internal ReusedPosition TrackReplacement(ulong index, ulong term)
        {
            var replacement = new ReusedPosition(index, term);
            Volatile.Write(ref _replacement, replacement);
            return replacement;
        }

        /// <summary>Holds successful learner replies until the test commits the suffix, while refusals can still trigger snapshot installation.</summary>
        /// <param name="to">The destination node.</param>
        /// <param name="group">The replica group.</param>
        /// <param name="token">Cancellation for the append attempt.</param>
        /// <returns>A task completing when the reply can reach the leader.</returns>
        internal Task WaitBeforeLearnerReplyAsync(string to, string group, CancellationToken token) =>
            _learnerReplies is { } ready && Same(_learner, to) && Same(_group, group) ? ready.Task.WaitAsync(token) : Task.CompletedTask;

        internal Task<FollowerLogAppendResult?> WaitBeforeSendingAsync(string from, string to, string group, in FollowerBatch batch)
        {
            if ((_leader != null && !Same(_leader, from)) || (_learner != null && !Same(_learner, to)) || !Same(_group, group))
                return Task.FromResult<FollowerLogAppendResult?>(null);

            foreach (var entry in batch.Entries)
            {
                if (!ReplicaEntryPolicy.IsControlRecord(entry.PayloadSpan) && Same(RangeMutationCodec.ReadData(in entry)?.OperationId, _operation))
                {
                    return _intercepted.TrySetResult(entry) && _learner != null
                        ? Task.FromException<FollowerLogAppendResult?>(new IOException("The learner suffix was interrupted before the first append."))
                        : _release.Task;
                }
            }

            return Task.FromResult<FollowerLogAppendResult?>(null);
        }

        internal Task<FollowerLogEntry> WaitForEntryAsync(CancellationToken token) => _intercepted.Task.WaitAsync(TimeSpan.FromSeconds(20), TimeProvider.System, token);

        private static bool Same(string? left, string right) => string.Equals(left, right, StringComparison.Ordinal);
    }

    internal sealed class HeldReplies : IDisposable
    {
        private readonly string _leader;
        private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly HeldReply _source;
        private readonly HeldReply _target;
        private int _isolated;

        internal HeldReplies(string leader, HeldReply source, HeldReply target)
        {
            _leader = leader;
            _source = source;
            _target = target;
        }

        internal (Task Source, Task Target) Confirmations { get; set; }

        public void Dispose()
        {
            Volatile.Write(ref _isolated, 0);
            Release();
        }

        internal bool Cuts(string from, string to, string group) =>
            Volatile.Read(ref _isolated) != 0 && (MatchesLeader(from) || MatchesLeader(to)) && (_source.Owns(group) || _target.Owns(group));

        internal async Task DeliverAsync(string group)
        {
            await _release.Task;
            var reply = _source.Owns(group) ? _source : _target;
            reply.MarkDelivered();
        }

        internal bool Intercept(string sender, string node, string group, ulong term) =>
            MatchesLeader(sender) && (_source.Intercept(node, group, term) || _target.Intercept(node, group, term));

        internal void Isolate() => Volatile.Write(ref _isolated, 1);

        internal void Release() => _ = _release.TrySetResult();

        internal Task WaitForDeliveryAsync(CancellationToken token) =>
            Task.WhenAll(_source.Delivered, _target.Delivered).WaitAsync(TimeSpan.FromSeconds(20), TimeProvider.System, token);

        internal Task WaitForRepliesAsync(CancellationToken token) => Task.WhenAll(_source.Held, _target.Held).WaitAsync(TimeSpan.FromSeconds(20), TimeProvider.System, token);

        private bool MatchesLeader(string node) => string.Equals(node, _leader, StringComparison.Ordinal);
    }

    internal sealed class HeldReply
    {
        private readonly TaskCompletionSource _delivered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Lock _gate = new();
        private readonly string _group;
        private readonly TaskCompletionSource _held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly HashSet<string> _nodes;

        private readonly int _required;
        private readonly ulong _term;
        private int _received;

        internal HeldReply(string group, ulong term, int required)
        {
            _nodes = new HashSet<string>(required, StringComparer.Ordinal);
            _required = required;
            _group = group;
            _term = term;
        }

        internal Task Delivered => _delivered.Task;

        internal Task Held => _held.Task;

        internal bool Intercept(string node, string group, ulong term)
        {
            if (term != _term || !Owns(group))
                return false;

            lock (_gate)
            {
                if (_nodes.Add(node) && _nodes.Count >= _required)
                    _ = _held.TrySetResult();
            }

            return true;
        }

        internal void MarkDelivered()
        {
            if (Interlocked.Increment(ref _received) >= _required)
                _ = _delivered.TrySetResult();
        }

        internal bool Owns(string group) => string.Equals(group, _group, StringComparison.Ordinal);
    }

    private sealed partial class Gateway : IReplicaRpcGateway, IReplicaVoteGateway
    {
        private readonly ReplicaBootstrapRpcGateway _bootstrap;
        private readonly string _from;
        private readonly ReplicaRpcGateway _inner;
        private readonly ReplicaNetworkFaults _limits;
        private readonly ReplicaTransferRpcGateway _transfer;

        internal Gateway(ReplicaRpcGateway inner, IServerClientPool pool, string from, ReplicaNetworkFaults limits)
        {
            _inner = inner;
            _transfer = new ReplicaTransferRpcGateway(pool);
            _bootstrap = new ReplicaBootstrapRpcGateway(pool);
            _from = from;
            _limits = limits;
        }

        public async Task<FollowerLogAppendResult> AppendEntriesAsync(string nodeId, ReplicaRpcHeader header, FollowerBatch batch, CancellationToken cancellationToken)
        {
            _limits.RequireLink(_from, nodeId, in header);
            if (Volatile.Read(ref _limits._pendingAppend) is { } pending)
            {
                if (await pending.WaitBeforeSendingAsync(_from, nodeId, header.GroupId, in batch) is { } replacement)
                {
                    _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
                    pending.DeliveryObserved();
                    return replacement;
                }

                _limits.RequireLink(_from, nodeId, in header);
            }

            var held = _limits.CaptureRound();
            var observe = _limits.Recovery?.Begin(header.GroupId, $"{(batch.Entries.Count == 0 ? "Heartbeat" : "Append")} {_from}->{nodeId}", cancellationToken);
            FollowerLogAppendResult reply;
            try
            {
                reply = await _inner.AppendEntriesAsync(nodeId, header, batch, cancellationToken);
            }
            catch (Exception error)
            {
                observe?.Invoke($"term={header.Term} prev={batch.PrevLogIndex} {error.GetType().Name}: {error.GetBaseException().Message}");
                throw;
            }

            observe?.Invoke(
                $"term={header.Term} prev={batch.PrevLogIndex} entries={batch.Entries.Count} success={reply.Success} replyTerm={reply.CurrentTerm} last={reply.LastLogIndex} refusal={reply.RefusalCode}");
            _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            if (reply.Success && Volatile.Read(ref _limits._pendingAppend) is { } learner)
            {
                learner.ObserveReply(header.GroupId, in batch, in reply);
                await learner.WaitBeforeLearnerReplyAsync(nodeId, header.GroupId, cancellationToken);
            }

            if (reply.Success && held?.Intercept(_from, nodeId, header.GroupId, header.Term) == true)
            {
                await held.DeliverAsync(header.GroupId);
                _limits.RequireLeaderLink(_from, nodeId, header.GroupId);
            }
            else
            {
                _limits.RequireLink(_from, nodeId, in header);
            }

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
            _limits.RequireCampaign(_from, header.GroupId);
            var observe = _limits.Recovery?.Begin(header.GroupId, $"{(preVote ? "PreVote" : "Vote")} {_from}->{nodeId}", cancellationToken);
            FollowerLogVoteResult reply;
            try
            {
                reply = await _inner.AskVoteAsync(preVote, nodeId, header, last, replyBudget, cancellationToken);
            }
            catch (Exception error)
            {
                observe?.Invoke($"term={header.Term} last={last} {error.GetType().Name}: {error.GetBaseException().Message}");
                throw;
            }

            observe?.Invoke($"term={header.Term} last={last} granted={reply.Granted} replyTerm={reply.CurrentTerm} refusal={reply.RefusalCode}");
            _limits.RequireLink(_from, nodeId, in header);
            return reply;
        }

        public async Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken)
        {
            _limits.ObservePreVote(_from, nodeId, in header);
            _limits.RequireLink(_from, nodeId, in header);
            _limits.RequireCampaign(_from, header.GroupId);
            var reply = await _inner.PreVoteAsync(nodeId, header, lastLogIndex, lastLogTerm, cancellationToken);
            _limits.RequireLink(_from, nodeId, in header);
            return reply;
        }

        public async Task<FollowerLogVoteResult> RequestVoteAsync(
            string nodeId,
            ReplicaRpcHeader header,
            ulong lastLogIndex,
            ulong lastLogTerm,
            CancellationToken cancellationToken)
        {
            _limits.RequireLink(_from, nodeId, in header);
            _limits.RequireCampaign(_from, header.GroupId);
            var reply = await _inner.RequestVoteAsync(nodeId, header, lastLogIndex, lastLogTerm, cancellationToken);
            _limits.RequireLink(_from, nodeId, in header);
            return reply;
        }

        public async Task SendTransferAsync(string target, ReplicaRpcHeader header, CancellationToken cancellationToken)
        {
            _limits.RequireLink(_from, target, in header);
            await _inner.SendTransferAsync(target, header, cancellationToken);
            _limits.RequireLeaderLink(_from, target, header.GroupId);
        }
    }
}
