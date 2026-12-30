using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Diagnostics;
using TUnit.Core;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Counts the election rounds the nodes of a test cluster ran, so a test can wait for campaigns that must fail instead of a fixed time.</summary>
/// <remarks>
/// A campaign starts with a pre-vote round that asks every other member of the group at once and awaits every call. A pre-vote call that
/// finished, whatever its outcome, counts once for its sender, group and target, so the pre-vote rounds a node ran in a group are the largest
/// count over its targets. One counter is registered on every node of the cluster; the sender of each call is the node that made it.
/// </remarks>
[ThreadSafe]
internal sealed class ElectionRoundCounter
{
    private readonly ConcurrentDictionary<(string GroupId, string Sender, string Target), int> _preVotes = new();

    internal Func<string, string, CancellationToken, Action<string>>? BeginBallot { get; init; }

    internal string[]? BroadcastMembers { get; init; }

    internal bool DropHints { get; init; }

    internal Action<string, string, string, string, ulong>? Observe { get; init; }

    private FailureTrace<Ballot>? Ballots { get; init; }

    internal static ElectionRoundCounter Traced()
    {
        var trace = FailureTrace<Ballot>.For(TestContext.GetRequiredCurrent(), static ballot => ballot.Describe());
        return new ElectionRoundCounter
        {
            Observe = (group, from, to, kind, term) => trace.Record(new Ballot(kind, group, from, to, term)),
            Ballots = trace,
        };
    }

    /// <summary>Gets the number of pre-vote rounds a node ran in a group so far.</summary>
    /// <param name="groupId">The replica group.</param>
    /// <param name="nodeId">The campaigning node.</param>
    /// <returns>The number of pre-vote rounds the node finished.</returns>
    internal int PreVoteRounds(string groupId, string nodeId)
    {
        var rounds = 0;
        foreach (var (key, count) in _preVotes)
        {
            if (count > rounds && string.Equals(key.GroupId, groupId, StringComparison.Ordinal) && string.Equals(key.Sender, nodeId, StringComparison.Ordinal))
                rounds = count;
        }

        return rounds;
    }

    /// <summary>Replaces the vote gateway of a node with one that counts the pre-vote calls it makes and delegates to the product gateway.</summary>
    /// <param name="services">The node service collection.</param>
    /// <exception cref="ArgumentNullException"><paramref name="services" /> is <see langword="null" />.</exception>
    internal void Register(TestServiceCollection services)
    {
        ArgumentNullException.ThrowIfNull(services);
        _ = services.RemoveAll<IReplicaVoteGateway>().AddSingleton<IReplicaVoteGateway>(sp => new CountingVoteGateway(sp.GetRequiredService<ReplicaRpcGateway>(), this));
    }

    /// <summary>Starts counting the pre-vote rounds of the given nodes from now on.</summary>
    /// <param name="groupId">The replica group.</param>
    /// <param name="nodes">The campaigning nodes.</param>
    /// <param name="rounds">The pre-vote rounds each node must finish after this call.</param>
    /// <returns>A condition that holds once every node finished the given number of pre-vote rounds in the group since this call.</returns>
    internal Func<bool> RoundsAfterNow(string groupId, string[] nodes, int rounds)
    {
        var baseline = new int[nodes.Length];
        for (var i = 0; i < nodes.Length; i++)
            baseline[i] = PreVoteRounds(groupId, nodes[i]);

        return () =>
        {
            for (var i = 0; i < nodes.Length; i++)
            {
                if (PreVoteRounds(groupId, nodes[i]) - baseline[i] < rounds)
                    return false;
            }

            return true;
        };
    }

    private void CountPreVote(string groupId, string sender, string target) => _ = _preVotes.AddOrUpdate((groupId, sender, target), 1, static (_, count) => count + 1);

    private readonly record struct Ballot(string Kind, string Group, string From, string To, ulong Term)
    {
        internal TimeSpan Budget { get; init; }
        internal bool Cancelled { get; init; }
        internal TimeSpan? Elapsed { get; init; }
        internal Exception? Error { get; init; }
        internal bool? Granted { get; init; }
        internal (ulong Index, ulong Term)? Last { get; init; }
        internal FollowerLogVoteResult? Result { get; init; }

        internal string Describe()
        {
            var line = $"{Kind} {Group} {From}->{To} term={Term}";
            if (Elapsed == null)
                return line;
            var details = Last == null ? string.Empty : $" last={Last} replyBudget={Budget}";
            var outcome = Result is { } vote ? $"granted={vote.Granted} replyTerm={vote.CurrentTerm} refusal={vote.RefusalCode}" : $"granted={Granted}";
            return $"{line} elapsed={Elapsed}{details} " + (Error == null ? outcome : $"cancelled={Cancelled} {Error}");
        }
    }

    [Immutable]
    private sealed class CountingVoteGateway : IReplicaVoteGateway
    {
        private readonly ElectionRoundCounter _counter;
        private readonly ReplicaRpcGateway _inner;

        internal CountingVoteGateway(ReplicaRpcGateway inner, ElectionRoundCounter counter)
        {
            _inner = inner;
            _counter = counter;
        }

        public Task<FollowerLogVoteResult> AskVoteAsync(
            bool preVote,
            string nodeId,
            ReplicaRpcHeader header,
            (ulong Index, ulong Term) last,
            (TimeSpan Timeout, TimeProvider Clock) replyBudget,
            CancellationToken cancellationToken)
        {
            if (preVote)
                return PreVoteCoreAsync(nodeId, header, last, replyBudget, cancellationToken);

            ObserveVote(nodeId, in header);
            return _counter.Ballots != null || _counter.BeginBallot != null
                ? TraceBallotAsync(false, nodeId, header, last, replyBudget, cancellationToken)
                : _inner.AskVoteAsync(false, nodeId, header, last, replyBudget, cancellationToken);
        }

        public Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            PreVoteCoreAsync(nodeId, header, (lastLogIndex, lastLogTerm), null, cancellationToken);

        public Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken)
        {
            ObserveVote(nodeId, in header);
            return _inner.RequestVoteAsync(nodeId, header, lastLogIndex, lastLogTerm, cancellationToken);
        }

        public Task SendTransferAsync(string target, ReplicaRpcHeader header, CancellationToken cancellationToken)
        {
            if (_counter.BroadcastMembers is not { } members)
                return SendHintAsync(target, in header, cancellationToken);

            var calls = new List<Task>();
            foreach (var member in members)
            {
                if (!string.Equals(member, header.SenderNodeId, StringComparison.Ordinal))
                    calls.Add(SendHintAsync(member, in header, cancellationToken));
            }

            return Task.WhenAll(calls);
        }

        private void ObserveVote(string nodeId, in ReplicaRpcHeader header) => _counter.Observe?.Invoke(header.GroupId, header.SenderNodeId, nodeId, "vote", header.Term);

        private async Task<FollowerLogVoteResult> PreVoteCoreAsync(
            string nodeId,
            ReplicaRpcHeader header,
            (ulong Index, ulong Term) last,
            (TimeSpan Timeout, TimeProvider Clock)? replyBudget,
            CancellationToken cancellationToken)
        {
            _counter.Observe?.Invoke(header.GroupId, header.SenderNodeId, nodeId, header.TransferSource == null ? "pre-vote" : "transfer-pre-vote", header.Term);
            try
            {
                var call = replyBudget switch
                {
                    null => _inner.PreVoteAsync(nodeId, header, last.Index, last.Term, cancellationToken),
                    { } budget when _counter.BeginBallot != null => TraceBallotAsync(true, nodeId, header, last, budget, cancellationToken),
                    { } budget => _inner.AskVoteAsync(true, nodeId, header, last, budget, cancellationToken),
                };
                return await call;
            }
            finally
            {
                _counter.CountPreVote(header.GroupId, header.SenderNodeId, nodeId);
            }
        }

        private Task SendHintAsync(string target, in ReplicaRpcHeader header, CancellationToken cancellationToken)
        {
            _counter.Observe?.Invoke(header.GroupId, header.SenderNodeId, target, "hint", header.Term);
            return _counter switch
            {
                { DropHints: true } => Task.CompletedTask,
                { Ballots: { } report } => TraceHintAsync(target, header, report, cancellationToken),
                _ => _inner.SendTransferAsync(target, header, cancellationToken),
            };
        }

        private async Task<FollowerLogVoteResult> TraceBallotAsync(
            bool preVote,
            string nodeId,
            ReplicaRpcHeader header,
            (ulong Index, ulong Term) last,
            (TimeSpan Timeout, TimeProvider Clock) replyBudget,
            CancellationToken cancellationToken)
        {
            var start = Stopwatch.GetTimestamp();
            var kind = preVote ? "PreVote" : "Vote";
            var complete = _counter.BeginBallot?.Invoke(header.GroupId, $"{kind} {header.SenderNodeId}->{nodeId}", cancellationToken);
            try
            {
                var result = await _inner.AskVoteAsync(preVote, nodeId, header, last, replyBudget, cancellationToken);
                complete?.Invoke($"term={header.Term} last={last} granted={result.Granted} replyTerm={result.CurrentTerm} refusal={result.RefusalCode}");
                _counter.Ballots?.Record(new Ballot(kind, header.GroupId, header.SenderNodeId, nodeId, header.Term)
                {
                    Last = last,
                    Elapsed = Stopwatch.GetElapsedTime(start),
                    Budget = replyBudget.Timeout,
                    Result = result,
                });
                return result;
            }
            catch (Exception error)
            {
                complete?.Invoke($"term={header.Term} last={last} {error.GetType().Name}: {error.GetBaseException().Message}");
                _counter.Ballots?.Record(new Ballot(kind, header.GroupId, header.SenderNodeId, nodeId, header.Term)
                {
                    Last = last,
                    Elapsed = Stopwatch.GetElapsedTime(start),
                    Budget = replyBudget.Timeout,
                    Cancelled = cancellationToken.IsCancellationRequested,
                    Error = error,
                });
                throw;
            }
        }

        private async Task TraceHintAsync(string target, ReplicaRpcHeader header, FailureTrace<Ballot> report, CancellationToken token)
        {
            var start = Stopwatch.GetTimestamp();
            try
            {
                var granted = await _inner.RequestTransferAsync(target, header, token);
                report.Record(new Ballot("Hint", header.GroupId, header.SenderNodeId, target, header.Term) { Elapsed = Stopwatch.GetElapsedTime(start), Granted = granted });
            }
            catch (Exception error)
            {
                report.Record(new Ballot("Hint", header.GroupId, header.SenderNodeId, target, header.Term)
                {
                    Elapsed = Stopwatch.GetElapsedTime(start),
                    Cancelled = token.IsCancellationRequested,
                    Error = error,
                });
                throw;
            }
        }
    }
}
