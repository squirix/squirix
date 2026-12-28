using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>The read-index rounds of one leader pipeline: a leader read is served only after a majority answered the leader in its term.</summary>
/// <remarks>
///     <para>
///     A round takes the commit index as its read index, sends a heartbeat to every idle follower, and completes once followers that, with the
///     leader, form a majority answered from their logs in the pipeline term to a request sent after the round started. A reply to a request
///     sent before the round started proves nothing about the time the read arrived, so it never counts, even when it arrives later; a busy
///     follower is counted by its next request, an append or the next heartbeat of the leader.
///     </para>
///     <para>
///     One round is in flight at a time. A reader that arrives while one is in flight waits for it to end and joins the next round, which
///     takes its read index after the reader arrived. A reply in a higher term fails every round for good: the pipeline term is over. No lease
///     and no local timer ever completes a round. Cancellation ends the wait of its reader only; the round goes on for the others. Every reader
///     of a failed round gets a refusal of its own.
///     </para>
/// </remarks>
[ThreadSafe]
internal sealed class ReplicaReadIndexRound
{
    private readonly int _leaderSlot;
    private readonly Lock _sync = new();
    private readonly ulong _term;
    private readonly ReplicaVotingConfiguration _voting;
    private Round? _current;
    private Func<ServerCallException>? _failure;
    private TaskCompletionSource? _idle;
    private long _started;

    /// <summary>Initializes a new instance of the <see cref="ReplicaReadIndexRound" /> class.</summary>
    /// <param name="term">The leader term of the pipeline.</param>
    /// <param name="replicaCount">The number of replicas of the group, the leader included; at most 64.</param>
    /// <param name="leaderSlot">The slot of the leader, which counts toward every majority without answering.</param>
    internal ReplicaReadIndexRound(ulong term, int replicaCount, int leaderSlot)
        : this(term, ReplicaVotingConfiguration.Stable(replicaCount), leaderSlot)
    {
    }

    /// <summary>Initializes a new instance of the <see cref="ReplicaReadIndexRound" /> class.</summary>
    /// <param name="term">The leader term of the pipeline.</param>
    /// <param name="voting">The voting configuration that must confirm the read.</param>
    /// <param name="leaderSlot">The lead voter slot.</param>
    internal ReplicaReadIndexRound(ulong term, in ReplicaVotingConfiguration voting, int leaderSlot)
    {
        ArgumentOutOfRangeException.ThrowIfZero(term);
        ArgumentOutOfRangeException.ThrowIfNegative(leaderSlot);
        ArgumentOutOfRangeException.ThrowIfGreaterThanOrEqual(leaderSlot, voting.SlotCount);
        if (!voting.Contains(leaderSlot))
            throw new ArgumentException("The read leader must belong to the voting configuration.", nameof(leaderSlot));

        _term = term;
        _voting = voting;
        _leaderSlot = leaderSlot;
    }

    internal ReplicaExpiryQuorum? ExpiryQuorum { private get; init; }

    /// <summary>Gets a value indicating whether a foreground read has waited on this round for at least ten milliseconds.</summary>
    internal bool HasSlowRead
    {
        get
        {
            lock (_sync)
                return _current is { } round && Stopwatch.GetElapsedTime(round.Started) >= TimeSpan.FromMilliseconds(10);
        }
    }

    /// <summary>Fails the round in flight and every later one: the pipeline closed, so its reads are unconfirmed.</summary>
    internal void Close() => Fail(ServerOpContract.ReadQuorumUnconfirmed);

    /// <summary>Waits until a round that started after this call confirms the leader term, and returns its read index.</summary>
    /// <typeparam name="TState">The type of the state handed to the callbacks.</typeparam>
    /// <param name="state">The state handed to the callbacks.</param>
    /// <param name="commitIndex">Reads the leader commit index; called under the round lock, so it must not block.</param>
    /// <param name="heartbeat">Sends a heartbeat to every idle follower, and to a busy one once its sender ran out of entries; called unlocked.</param>
    /// <param name="cancellationToken">Cancellation token; it ends this wait only.</param>
    /// <returns>The read index: the commit index taken after this call started, confirmed by a majority in the leader term.</returns>
    /// <exception cref="ServerCallException">
    /// A follower answered in a higher term (stale-term, FailedPrecondition), or the pipeline closed (the read quorum is unconfirmed,
    /// Unavailable).
    /// </exception>
    internal async ValueTask<ulong> ConfirmAsync<TState>(TState state, Func<TState, ulong> commitIndex, Action<TState> heartbeat, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(commitIndex);
        ArgumentNullException.ThrowIfNull(heartbeat);
        var arrival = -1L;
        while (true)
        {
            var (round, readIndex, idle, started) = Join(ref arrival, state, commitIndex);
            if (started)
                heartbeat(state);

            if (round != null)
            {
                // A round its own heartbeat already confirmed costs no wait.
                var confirmed = round.IsCompleted ? await round.ConfigureAwait(false) : await round.WaitAsync(cancellationToken).ConfigureAwait(false);
                return confirmed ? readIndex : throw Refusal();
            }

            await idle!.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>Counts a follower reply toward the round in flight, or fails every round on a higher term.</summary>
    /// <param name="ticket">The ticket taken before the request was sent.</param>
    /// <param name="slot">The slot of the follower.</param>
    /// <param name="reply">The reply.</param>
    /// <remarks>
    /// Only an answer from the follower's log is a contact, as the election state counts it: accepted, a log mismatch, or a log not ready
    /// yet. Never throws.
    /// </remarks>
    internal void Observe(long ticket, int slot, in FollowerLogAppendResult reply)
    {
        if (reply.CurrentTerm > _term)
        {
            Fail(static () => StaleTermFailure.Create(null, 0));
            return;
        }

        if (!IsFollowerContact(slot, in reply))
            return;

        // Publish the clock sample before a quorum can wake a TTL reader on another thread.
        ExpiryQuorum?.Observe(slot, in reply);
        Round confirmed;
        TaskCompletionSource? idle;
        lock (_sync)
        {
            if (_current is not { } round || ticket != round.Sequence)
                return;

            round.Acknowledged |= 1UL << slot;
            if (!_voting.HasQuorum(round.Acknowledged | (1UL << _leaderSlot)))
                return;

            confirmed = round;
            idle = _idle;
            _current = null;
            _idle = null;
        }

        _ = confirmed.Done.TrySetResult(true);
        _ = idle?.TrySetResult();
    }

    /// <summary>Only the pipeline's own senders can contribute contact to the round active when they sent a request.</summary>
    /// <param name="inner">The follower transport.</param>
    /// <param name="members">The group members in slot order.</param>
    /// <param name="header">The immutable request identity shared by this pipeline's follower senders.</param>
    /// <returns>The observing transport.</returns>
    /// <exception cref="ArgumentException">The header or membership does not identify the current pipeline.</exception>
    internal IReplicaRpcGateway Observing(IReplicaRpcGateway inner, string[] members, in ReplicaRpcHeader header)
    {
        ArgumentNullException.ThrowIfNull(inner);
        ArgumentNullException.ThrowIfNull(members);
        var invalid = header.Term != _term || members.Length != _voting.SlotCount || !string.Equals(header.LeaderNodeId, members[_leaderSlot], StringComparison.Ordinal) ||
                      !string.Equals(header.SenderNodeId, header.LeaderNodeId, StringComparison.Ordinal) || string.IsNullOrEmpty(header.GroupId);
        return invalid
            ? throw new ArgumentException("Read observer requires the current pipeline identity.", nameof(header))
            : new ObservingGateway(this, inner, members, in header);
    }

    /// <summary>Gets the ticket of a request about to be sent: the sequence number of the last round started.</summary>
    /// <returns>The ticket; a reply counts only toward the exact round of its request.</returns>
    internal long Ticket() => Volatile.Read(ref _started);

    private static bool IsContact(in FollowerLogAppendResult reply) => reply.Success ||
                                                                       string.Equals(reply.RefusalCode, FollowerLogRefusal.LogMismatch, StringComparison.Ordinal) || string.Equals(
                                                                           reply.RefusalCode,
                                                                           FollowerLogRefusal.NotReady,
                                                                           StringComparison.Ordinal);

    /// <summary>Fails the round in flight and every later one.</summary>
    /// <param name="failure">Creates the refusal of each reader, so no two readers share one exception.</param>
    private void Fail(Func<ServerCallException> failure)
    {
        Round? current;
        TaskCompletionSource? idle;
        lock (_sync)
        {
            if (_failure != null)
                return;

            _failure = failure;
            current = _current;
            idle = _idle;
            _current = null;
            _idle = null;
        }

        _ = current?.Done.TrySetResult(false);

        // The readers waiting for the round in flight retry and find the failure.
        _ = idle?.TrySetResult();
    }

    /// <summary>Tells whether a reply in this term is a contact from a follower slot a round can count.</summary>
    /// <param name="slot">The slot of the follower.</param>
    /// <param name="reply">The reply.</param>
    /// <returns><see langword="false" /> for another term, the leader's own slot, a slot out of range, or a reply that is not a contact.</returns>
    private bool IsFollowerContact(int slot, in FollowerLogAppendResult reply) =>
        reply.CurrentTerm == _term && slot != _leaderSlot && _voting.Contains(slot) && IsContact(in reply);

    /// <summary>Joins a round that started after the reader arrived, starts one when none is in flight, or waits for the one in flight.</summary>
    /// <typeparam name="TState">The type of the state handed to <paramref name="commitIndex" />.</typeparam>
    /// <param name="arrival">The sequence number of the last round started when the reader arrived; set on the first call.</param>
    /// <param name="state">The state handed to <paramref name="commitIndex" />.</param>
    /// <param name="commitIndex">Reads the leader commit index.</param>
    /// <returns>
    /// The completion of the round to wait for, <see langword="false" /> once it failed, with its read index; or the end of the round in
    /// flight to wait for; and whether this call started the round.
    /// </returns>
    private (Task<bool>? Round, ulong ReadIndex, Task? Idle, bool Started) Join<TState>(ref long arrival, TState state, Func<TState, ulong> commitIndex)
    {
        lock (_sync)
        {
            if (_failure != null)
                return (Task.FromResult(false), 0UL, null, false);

            if (arrival < 0)
                arrival = _started;

            if (_current is { } current)
            {
                if (current.Sequence > arrival)
                    return (current.Done.Task, current.ReadIndex, null, false);

                _idle ??= new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                return (null, 0UL, _idle.Task, false);
            }

            // The read index is taken before the sequence number is published, so a request that carries the new ticket is sent after it.
            var readIndex = commitIndex(state);
            var sequence = _started + 1;
            Volatile.Write(ref _started, sequence);
            if (_voting.HasQuorum(1UL << _leaderSlot))
                return (Task.FromResult(true), readIndex, null, false);

            _current = new Round(sequence, readIndex);
            return (_current.Done.Task, readIndex, null, true);
        }
    }

    /// <summary>Creates the refusal of one reader of a failed round.</summary>
    /// <returns>The refusal.</returns>
    private ServerCallException Refusal()
    {
        lock (_sync)
            return ThrowHelper.Required(_failure, "Only a failed round refuses its readers.")();
    }

    /// <summary>Follower transport that hands every reply, with the ticket taken before its request, to the rounds.</summary>
    [Immutable]
    private sealed class ObservingGateway : IReplicaRpcGateway
    {
        private readonly ReplicaRpcHeader _header;
        private readonly IReplicaRpcGateway _inner;
        private readonly string[] _members;
        private readonly ReplicaReadIndexRound _rounds;

        internal ObservingGateway(ReplicaReadIndexRound rounds, IReplicaRpcGateway inner, string[] members, in ReplicaRpcHeader header)
        {
            _header = header;
            _rounds = rounds;
            _inner = inner;
            _members = members;
        }

        public async Task<FollowerLogAppendResult> AppendEntriesAsync(string nodeId, ReplicaRpcHeader header, FollowerBatch batch, CancellationToken cancellationToken)
        {
            // A mismatched sender must not solicit a reply for another group on this pipeline's behalf.
            if (header != _header)
                return new FollowerLogAppendResult(false, FollowerLogRefusal.TopologyMismatch, 0, 0);

            var ticket = _rounds.Ticket();
            var result = await _inner.AppendEntriesAsync(nodeId, header, batch, cancellationToken).ConfigureAwait(false);
            var slot = Array.IndexOf(_members, nodeId);
            if (slot >= 0)
                _rounds.Observe(ticket, slot, in result);

            return result;
        }
    }

    /// <summary>One read-index round: its sequence number, read index, the follower slots that answered, and its completion.</summary>
    private sealed class Round
    {
        internal Round(long sequence, ulong readIndex)
        {
            Sequence = sequence;
            ReadIndex = readIndex;
        }

        /// <summary>Gets or sets the bit mask of the follower slots that answered in the term to a request sent after the round started.</summary>
        /// <remarks>Read and written under the lock of the owning rounds.</remarks>
        internal ulong Acknowledged { get; set; }

        /// <summary>Gets the completion of the round: <see langword="true" /> once confirmed, <see langword="false" /> once failed.</summary>
        internal TaskCompletionSource<bool> Done { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal ulong ReadIndex { get; }

        internal long Sequence { get; }

        internal long Started { get; } = Stopwatch.GetTimestamp();
    }
}
