using System;
using System.Threading;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Owns fail-closed participation state for the fixed slots of one replica group.</summary>
[ThreadSafe]
internal sealed class ReplicaEligibility
{
    private readonly ReplicaProgress[] _progress;
    private readonly ReplicaParticipantState[] _states;
    private readonly Lock _sync = new();

    /// <summary>Initializes a new instance of the <see cref="ReplicaEligibility" /> class with every participant recovering.</summary>
    /// <param name="replicaCount">Fixed replica count.</param>
    internal ReplicaEligibility(int replicaCount)
    {
        if (replicaCount is < 1 or > PolicyOptions.MaxReplicaCount + 1)
            throw new ArgumentOutOfRangeException(nameof(replicaCount), $"Replica count must be between 1 and {PolicyOptions.MaxReplicaCount + 1}.");

        ReplicaCount = replicaCount;
        _progress = new ReplicaProgress[replicaCount];
        _states = new ReplicaParticipantState[replicaCount];
    }

    /// <summary>Initializes a new instance of the <see cref="ReplicaEligibility" /> class for both voter sets.</summary>
    /// <param name="configuration">The durable membership defining these slots.</param>
    internal ReplicaEligibility(ReplicaVotingRecord configuration)
        : this(configuration.Voting.SlotCount)
    {
        Configuration = configuration;
    }

    /// <summary>Gets the membership verified by this table, or null for static slots.</summary>
    internal ReplicaVotingRecord? Configuration { get; }

    /// <summary>Gets the fixed replica count.</summary>
    internal int ReplicaCount { get; }

    /// <summary>Returns whether every current voter, including the leader, may count in the write quorum.</summary>
    /// <returns><see langword="true" /> when all voters are verified ready.</returns>
    internal bool AllCanCountInWriteQuorum()
    {
        lock (_sync)
        {
            for (var i = 0; i < _states.Length; i++)
            {
                // A finalized replacement retains the departed member's slot to keep voter indexes stable.
                if (Configuration?.Voting.Contains(i) != false && _states[i] != ReplicaParticipantState.Ready)
                    return false;
            }
        }

        return true;
    }

    /// <summary>
    /// Returns how many probe answers complete a write majority together with the slots that already count. Only an accepted probe and a log
    /// mismatch are such answers; an incomplete follower answered but cannot form a majority.
    /// </summary>
    /// <param name="leaderReplicaIndex">Zero-based slot of the leader.</param>
    /// <returns>
    /// The answers still needed, or <see cref="int.MaxValue" /> when the slots that count already form a majority, so the probes of the
    /// remaining followers are all awaited.
    /// </returns>
    internal int AnswersForMajority(int leaderReplicaIndex)
    {
        var counting = CanCountInWriteQuorum(leaderReplicaIndex) ? 1 : 0;
        var slots = new ReplicaSlots(leaderReplicaIndex);
        for (var i = 0; i < ReplicaCount; i++)
        {
            if (slots.IsFollower(i) && CanCountInWriteQuorum(i))
                counting++;
        }

        var needed = (ReplicaCount / 2) + 1 - counting;
        return needed <= 0 ? int.MaxValue : needed;
    }

    /// <summary>Returns whether the participant may count toward a write quorum.</summary>
    /// <param name="replicaIndex">Zero-based replica slot.</param>
    /// <returns><see langword="true" /> only for a verified ready participant.</returns>
    internal bool CanCountInWriteQuorum(int replicaIndex) => IsReady(replicaIndex);

    /// <summary>Returns whether the participant may vote in an election.</summary>
    /// <param name="replicaIndex">Zero-based replica slot.</param>
    /// <returns><see langword="true" /> only for a verified ready participant.</returns>
    internal bool CanVote(int replicaIndex) => IsReady(replicaIndex);

    /// <summary>Clears the retained progress of a participant, so the next report is not compared with an earlier one.</summary>
    /// <param name="replicaIndex">Zero-based replica slot.</param>
    /// <remarks>A ready participant moves to catching up; catching up and recovering keep their state.</remarks>
    internal void Forget(int replicaIndex)
    {
        ValidateIndex(replicaIndex);
        lock (_sync)
        {
            _progress[replicaIndex] = default;
            if (_states[replicaIndex] == ReplicaParticipantState.Ready)
                _states[replicaIndex] = ReplicaParticipantState.CatchingUp;
        }
    }

    /// <summary>Returns whether a majority of the slots may count in the write quorum.</summary>
    /// <param name="configuration">The effective voting configuration, if it differs from a stable full table.</param>
    /// <returns><see langword="true" /> when the configured write majorities are verified ready.</returns>
    internal bool HasWriteMajority(ReplicaVotingConfiguration? configuration = null)
    {
        var voting = configuration ?? ReplicaVotingConfiguration.Stable(ReplicaCount);
        if (voting.SlotCount != ReplicaCount)
            return false;

        lock (_sync)
        {
            ulong ready = 0;
            for (var slot = 0; slot < _states.Length; slot++)
            {
                if (_states[slot] == ReplicaParticipantState.Ready)
                    ready |= 1UL << slot;
            }

            return voting.HasQuorum(ready);
        }
    }

    /// <summary>Returns the state and the last retained progress report of a participant, read together.</summary>
    /// <param name="replicaIndex">Zero-based replica slot.</param>
    /// <returns>The participant state and its retained progress report.</returns>
    internal (ReplicaParticipantState State, ReplicaProgress Progress) ReadSlot(int replicaIndex)
    {
        ValidateIndex(replicaIndex);
        lock (_sync)
            return (_states[replicaIndex], _progress[replicaIndex]);
    }

    /// <summary>Returns the participant state.</summary>
    /// <param name="replicaIndex">Zero-based replica slot.</param>
    /// <returns>The participant state.</returns>
    internal ReplicaParticipantState StateFor(int replicaIndex)
    {
        ValidateIndex(replicaIndex);
        lock (_sync)
            return _states[replicaIndex];
    }

    /// <summary>Moves a ready participant that did not acknowledge an entry back to catching up and clears its verified progress.</summary>
    /// <param name="replicaIndex">Zero-based replica slot.</param>
    /// <param name="logIndex">The log index the participant did not acknowledge.</param>
    /// <returns>
    /// <see langword="true" /> when the participant was ready and its verified progress does not reach <paramref name="logIndex" />; a
    /// stale failure for an index it was verified to hold, and any state other than ready, are left as they are.
    /// </returns>
    internal bool TryDemote(int replicaIndex, ulong logIndex)
    {
        ValidateIndex(replicaIndex);
        lock (_sync)
        {
            if (_states[replicaIndex] != ReplicaParticipantState.Ready || _progress[replicaIndex].MatchIndex >= logIndex)
                return false;

            _progress[replicaIndex] = default;
            _states[replicaIndex] = ReplicaParticipantState.CatchingUp;
            return true;
        }
    }

    /// <summary>Records monotonic catch-up progress and excludes the participant from authority paths.</summary>
    /// <param name="replicaIndex">Zero-based replica slot.</param>
    /// <param name="progress">Verified progress report.</param>
    /// <returns><see langword="true" /> when the report was accepted.</returns>
    internal bool TryMarkCatchingUp(int replicaIndex, in ReplicaProgress progress)
    {
        ValidateIndex(replicaIndex);
        lock (_sync)
        {
            if (!progress.IsValid)
            {
                // A participant that reports structurally invalid progress cannot be trusted to hold
                // its ready verdict: demote it back to catch-up instead of letting it keep authority.
                if (_states[replicaIndex] != ReplicaParticipantState.Ready)
                    return false;
                _progress[replicaIndex] = default;
                _states[replicaIndex] = ReplicaParticipantState.CatchingUp;
                return false;
            }

            var previous = _progress[replicaIndex];
            _states[replicaIndex] = ReplicaParticipantState.CatchingUp;
            if (!previous.TopologyFingerprint.IsEmpty && (progress.NextIndex < previous.NextIndex || progress.MatchIndex < previous.MatchIndex ||
                                                          progress.CommitIndex < previous.CommitIndex || progress.LastTerm < previous.LastTerm))
                return false;

            _progress[replicaIndex] = progress.WithOwnedFingerprint();
            return true;
        }
    }

    /// <summary>Transitions a participant to ready from a caller-verified report; refuses an invalid report, and keeps a report below the recorded floor catching up.</summary>
    /// <param name="replicaIndex">Zero-based replica slot.</param>
    /// <param name="progress">Caller-verified progress report.</param>
    /// <returns><see langword="true" /> when the participant became ready.</returns>
    internal bool TryMarkReady(int replicaIndex, in ReplicaProgress progress)
    {
        ValidateIndex(replicaIndex);
        lock (_sync)
        {
            if (!progress.IsValid)
            {
                if (_states[replicaIndex] != ReplicaParticipantState.Ready)
                    return false;
                _progress[replicaIndex] = default;
                _states[replicaIndex] = ReplicaParticipantState.CatchingUp;
                return false;
            }

            var previous = _progress[replicaIndex];
            if (!previous.TopologyFingerprint.IsEmpty && (progress.NextIndex < previous.NextIndex || progress.MatchIndex < previous.MatchIndex ||
                                                          progress.CommitIndex < previous.CommitIndex || progress.LastTerm < previous.LastTerm))
            {
                _states[replicaIndex] = ReplicaParticipantState.CatchingUp;
                return false;
            }

            _progress[replicaIndex] = progress.WithOwnedFingerprint();
            _states[replicaIndex] = ReplicaParticipantState.Ready;
            return true;
        }
    }

    private bool IsReady(int replicaIndex)
    {
        ValidateIndex(replicaIndex);
        lock (_sync)
            return _states[replicaIndex] == ReplicaParticipantState.Ready;
    }

    private void ValidateIndex(int replicaIndex)
    {
        if (replicaIndex < 0 || replicaIndex >= ReplicaCount)
            throw new ArgumentOutOfRangeException(nameof(replicaIndex));
    }
}
