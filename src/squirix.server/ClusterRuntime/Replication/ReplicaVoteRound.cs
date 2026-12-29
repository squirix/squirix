using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Http;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>One pre-vote or vote round of a candidate: every other member asked at once, each reply bounded by the vote timeout.</summary>
/// <remarks>
/// The round ends once its outcome is decided: a majority granted, a majority can no longer be reached, or a reply reported a term above
/// the candidate's. Calls still unanswered are canceled and awaited, so no reply arrives after the round ended, a canceled call reports
/// no term, and a silent member adds no vote timeout to a decided round. An unreachable or slow voter is no vote, never a grant and
/// never an observed term. The candidate counts for itself.
/// </remarks>
[Immutable]
internal sealed class ReplicaVoteRound
{
    private readonly string[] _members;
    private readonly int _selfSlot;
    private readonly ReplicaGroupState _state;
    private readonly IReplicaVoteGateway _votes;
    private readonly ReplicaVotingConfiguration _voting;

    /// <summary>Initializes a new instance of the <see cref="ReplicaVoteRound" /> class.</summary>
    /// <param name="votes">The vote RPCs.</param>
    /// <param name="members">The members of the group in slot order.</param>
    /// <param name="selfSlot">The slot of this node, which is not asked.</param>
    /// <param name="state">The election state, whose options and clock bound every reply.</param>
    internal ReplicaVoteRound(IReplicaVoteGateway votes, string[] members, int selfSlot, ReplicaGroupState state)
        : this(votes, members, selfSlot, state, ReplicaVotingConfiguration.Stable(members.Length))
    {
    }

    /// <summary>Initializes a new instance of the <see cref="ReplicaVoteRound" /> class.</summary>
    /// <param name="votes">The vote RPCs.</param>
    /// <param name="members">The distinct member identities in slot order.</param>
    /// <param name="selfSlot">The slot of this node.</param>
    /// <param name="state">The group state.</param>
    /// <param name="voting">The current voting configuration.</param>
    internal ReplicaVoteRound(IReplicaVoteGateway votes, string[] members, int selfSlot, ReplicaGroupState state, in ReplicaVotingConfiguration voting)
    {
        if (members.Length != voting.SlotCount)
            throw new ArgumentException("Voting configuration and member table sizes differ.", nameof(members));

        var identities = new HashSet<string>(StringComparer.Ordinal);
        foreach (var member in members)
        {
            if (!identities.Add(member))
                throw new ArgumentException("Voting slots must identify distinct members.", nameof(members));
        }

        _voting = voting;
        _votes = votes;
        _members = members;
        _selfSlot = selfSlot;
        _state = state;
    }

    /// <summary>Runs the round and counts it.</summary>
    /// <param name="preVote">Whether this is the pre-vote round, whose grants count at any reply term.</param>
    /// <param name="header">The envelope; its term is the proposed or candidate term.</param>
    /// <param name="ownTerm">The durable term of the candidate; a reply reporting a higher term ends the round.</param>
    /// <param name="last">The last entry of the candidate log.</param>
    /// <param name="cancellationToken">Cancellation token; its cancellation ends the round by throwing.</param>
    /// <returns>
    /// The grants, this node included, and the highest term a refusal reported among the replies received before the round ended. A vote
    /// counts only when it is granted with a reply term equal to the candidate term; a pre-vote counts when it is granted.
    /// </returns>
    /// <remarks>No call outlives the round: the ones still unanswered once the outcome is decided are canceled and awaited.</remarks>
    internal async Task<(int Granted, ulong Highest, bool HasQuorum)> RunAsync(
        bool preVote,
        ReplicaRpcHeader header,
        ulong ownTerm,
        (ulong Index, ulong Term) last,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!_voting.Contains(_selfSlot))
            return (0, 0, false);

        var calls = new List<Task<(ulong Voter, FollowerLogVoteResult? Reply)>>(_members.Length);
        var pending = new List<Task<(ulong Voter, FollowerLogVoteResult? Reply)>>(_members.Length);
        using var round = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var granted = 1UL << _selfSlot;
        var pendingVoters = _voting.Voters & ~granted;
        for (var remaining = pendingVoters; remaining != 0; remaining &= remaining - 1)
        {
            var slot = BitOperations.TrailingZeroCount(remaining);
            var call = AskAsync(preVote, slot, header, last, cancellationToken, round.Token);
            calls.Add(call);
            pending.Add(call);
        }

        var highest = 0UL;
        while (pending.Count > 0 && !_voting.HasQuorum(granted) && _voting.HasQuorum(granted | pendingVoters) && highest <= ownTerm)
        {
            var finished = await Task.WhenAny(pending).ConfigureAwait(false);

            // One entry leaves per finished call, even when two calls share a task instance: they then share the result too.
            pending.RemoveAt(pending.IndexOf(finished));
            if (!finished.IsCompletedSuccessfully)
                break;

            var answer = await finished.ConfigureAwait(false);
            pendingVoters &= ~answer.Voter;
            Tally(answer, preVote, header.Term, ref granted, ref highest);
        }

        // Calls given up are canceled and awaited, so none outlives the round; a faulted one rethrows here.
        await round.CancelAsync().ConfigureAwait(false);
        _ = await Task.WhenAll(calls).ConfigureAwait(false);
        cancellationToken.ThrowIfCancellationRequested();

        // The calls still in the list are exactly the ones not tallied above; the own slot is never in it.
        var rest = await Task.WhenAll(pending).ConfigureAwait(false);
        for (var i = 0; i < rest.Length; i++)
            Tally(rest[i], preVote, header.Term, ref granted, ref highest);

        return (BitOperations.PopCount(granted), highest, _voting.HasQuorum(granted));
    }

    private static void Tally((ulong Voter, FollowerLogVoteResult? Reply) answer, bool preVote, ulong term, ref ulong granted, ref ulong highest)
    {
        if (answer.Reply is not { } reply)
            return;

        if (reply.Granted && (preVote || reply.CurrentTerm == term))
            granted |= answer.Voter;
        else if (reply.CurrentTerm > highest)
            highest = reply.CurrentTerm;
    }

    private async Task<(ulong Voter, FollowerLogVoteResult? Reply)> AskAsync(
        bool preVote,
        int slot,
        ReplicaRpcHeader header,
        (ulong Index, ulong Term) last,
        CancellationToken cancellationToken,
        CancellationToken giveUp)
    {
        var voter = 1UL << slot;
        try
        {
            var reply = await _votes.AskVoteAsync(preVote, _members[slot], header, last, (_state.Options.VoteRpcTimeout, _state.Clock), giveUp).ConfigureAwait(false);
            return (voter, reply);
        }
        catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
        {
            return (voter, null);
        }
        catch (Exception exception) when (exception is ServerCallException or IOException or HttpRequestException or TimeoutException or InvalidOperationException)
        {
            return (voter, null);
        }
    }
}
