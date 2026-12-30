using System;
using System.Collections.Generic;
using System.IO;
using System.Net.Http;
using System.Numerics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Leader-side Log Matching verification that lets a restarted replica slot rejoin the write quorum.</summary>
/// <remarks>
/// The probe is an empty append naming the leader's last log entry as its predecessor. A follower accepts it only
/// when it holds an entry at that index with the same term, and by the Log Matching Property its whole prefix is
/// then identical to the leader's. The probe never truncates or appends, and only advances the follower commit
/// index to <c language="csharp">min(leaderCommit, prevIndex)</c>. Readiness rests on Log Matching plus the topology
/// fingerprint and generation the follower checks on every RPC.
/// A follower whose probe mismatched is marked catching up here and repaired by an entry catch-up session through its sender.
/// </remarks>
internal static class ReplicaReadinessProbe
{
    /// <summary>Admits a catching-up follower slot that a catch-up session verified to hold the leader log exactly through an index.</summary>
    /// <param name="eligibility">Participation gates of the owned group.</param>
    /// <param name="replicaIndex">Zero-based follower slot.</param>
    /// <param name="result">The session result; its held index and term are the verified prefix.</param>
    /// <param name="leaderCommit">The leader commit index read under the commit gate.</param>
    /// <param name="fingerprint">Replica identity fingerprint.</param>
    /// <param name="generation">Static configuration generation.</param>
    /// <param name="coordinator">Running coordinator whose quorum is raised to the held index before the slot may count.</param>
    /// <remarks>Runs under the commit gate. A slot that left the catching-up state meanwhile, verified by a probe, is left alone.</remarks>
    internal static void AdmitCaughtUp(
        ReplicaEligibility eligibility,
        int replicaIndex,
        in ReplicaCatchUpResult result,
        ulong leaderCommit,
        ReadOnlyMemory<byte> fingerprint,
        ulong generation,
        ReplicaCommitCoordinator coordinator)
    {
        ArgumentNullException.ThrowIfNull(eligibility);
        ArgumentNullException.ThrowIfNull(coordinator);
        if (result.Outcome != ReplicaCatchUpOutcome.CaughtUp || eligibility.StateFor(replicaIndex) != ReplicaParticipantState.CatchingUp)
            return;

        var held = result.HeldThrough;
        var progress = new ReplicaProgress(held + 1, held, Math.Min(leaderCommit, held), result.HeldTerm, fingerprint, generation);

        // Order matters: the quorum match index must be raised before the slot can count.
        coordinator.AdmitReplica(replicaIndex, held);
        _ = eligibility.TryMarkReady(replicaIndex, in progress);
    }

    /// <summary>Applies the probe verdict of every follower slot.</summary>
    /// <param name="eligibility">Participation gates of the owned group.</param>
    /// <param name="leaderReplicaIndex">Zero-based slot of the leader, which no probe verdict touches.</param>
    /// <param name="results">Per-slot probe outcomes; slots that were not probed carry the default unreachable verdict.</param>
    /// <param name="leader">Leader log status the probes were built from.</param>
    /// <param name="fingerprint">Replica identity fingerprint.</param>
    /// <param name="generation">Static configuration generation.</param>
    /// <param name="coordinator">Running coordinator to re-base, or <see langword="null" /> before it exists.</param>
    internal static void ApplyAll(
        ReplicaEligibility eligibility,
        int leaderReplicaIndex,
        ReplicaProbeResult[] results,
        in FollowerLogStatus leader,
        ReadOnlyMemory<byte> fingerprint,
        ulong generation,
        ReplicaCommitCoordinator? coordinator)
    {
        ArgumentNullException.ThrowIfNull(results);
        var slots = new ReplicaSlots(leaderReplicaIndex);
        for (var i = 0; i < results.Length; i++)
        {
            if (slots.IsFollower(i))
                Apply(eligibility, i, in results[i], in leader, fingerprint, generation, coordinator);
        }
    }

    /// <summary>Marks the leader's own slot ready from its durable log tail.</summary>
    /// <param name="eligibility">Participation gates of the owned group.</param>
    /// <param name="leaderReplicaIndex">Zero-based slot of the leader.</param>
    /// <param name="leader">Leader log status; an uncommitted tail is part of the leader's durable log and counts toward its slot.</param>
    /// <param name="fingerprint">Replica identity fingerprint.</param>
    /// <param name="generation">Static configuration generation.</param>
    internal static void MarkLeaderReady(ReplicaEligibility eligibility, int leaderReplicaIndex, in FollowerLogStatus leader, ReadOnlyMemory<byte> fingerprint, ulong generation)
    {
        ArgumentNullException.ThrowIfNull(eligibility);

        // The slot starts fresh at each launch: progress retained from an earlier leadership may exceed a tail another leader shortened.
        eligibility.Forget(leaderReplicaIndex);
        if (leader.Readiness != FollowerLogReadiness.Ready)
            return;

        var progress = TailProgress(in leader, fingerprint, generation);
        _ = eligibility.TryMarkReady(leaderReplicaIndex, in progress);
    }

    /// <summary>Selects followers and the early completion condition from one snapshot of voter readiness.</summary>
    /// <param name="eligibility">The participation state of the group.</param>
    /// <param name="leaderReplicaIndex">The leader slot, never probed.</param>
    /// <param name="timeout">Per-follower timeout.</param>
    /// <param name="untilMajority">Whether a newly reached quorum can end this round.</param>
    /// <returns>The selected slots and the budget for this round.</returns>
    internal static (bool[] Candidates, ReplicaProbeBudget Budget) Plan(ReplicaEligibility eligibility, int leaderReplicaIndex, TimeSpan timeout, bool untilMajority)
    {
        ArgumentNullException.ThrowIfNull(eligibility);
        var ready = eligibility.ReadyVoters();
        var voting = eligibility.Voting;
        var pending = voting.Voters & ~ready;
        var candidates = new bool[eligibility.ReplicaCount];
        for (var i = 0; i < candidates.Length; i++)
            candidates[i] = i != leaderReplicaIndex && (pending & (1UL << i)) != 0;

        // Once a majority is ready, let the remaining voters answer so they can rejoin.
        if (!untilMajority || voting.HasQuorum(ready))
            return (candidates, new ReplicaProbeBudget(timeout, int.MaxValue));

        var budget = eligibility.Configuration == null
            ? new ReplicaProbeBudget(timeout, voting.OldMajority - BitOperations.PopCount(ready))
            : new ReplicaProbeBudget(timeout, int.MaxValue, voting, ready);
        return (candidates, budget);
    }

    /// <summary>Probes the selected follower slots in parallel.</summary>
    /// <param name="gateway">Follower replication RPCs.</param>
    /// <param name="targets">Ordered group members and flags selecting the slots to probe; the leader slot is never selected.</param>
    /// <param name="header">Replication envelope identity.</param>
    /// <param name="leader">Leader log status naming the entry the followers must hold.</param>
    /// <param name="budget">
    /// Per-probe timeout and the answers after which the probes still pending are given up. Only an accepted probe and a log mismatch count: an
    /// incomplete follower answered but cannot take part in a majority, so it does not end the round.
    /// </param>
    /// <param name="election">The election state of the group, or <see langword="null" /> for a group led statically.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Per-slot outcomes; unselected and given-up slots carry the default unreachable verdict.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="targets" /> contains a null array.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="budget" /> asks for fewer than one answer.</exception>
    /// <remarks>No probe outlives the call: the ones given up are canceled and awaited.</remarks>
    internal static async Task<ReplicaProbeResult[]> ProbeAllAsync(
        IReplicaRpcGateway gateway,
        (bool[] Candidates, string[] Members) targets,
        ReplicaRpcHeader header,
        FollowerLogStatus leader,
        ReplicaProbeBudget budget,
        ReplicaGroupState? election,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(gateway);
        var (candidates, members) = targets;
        if (candidates == null || members == null)
            throw new ArgumentNullException(nameof(targets));

        ArgumentOutOfRangeException.ThrowIfLessThan(budget.AnswersNeeded, 1);
        var batch = new FollowerBatch([], header.LeaderNodeId, header.Term, leader.LastLogIndex, leader.LastLogTerm, leader.CommitIndex);
        var results = new ReplicaProbeResult[candidates.Length];
        var probes = new List<Task<(int Slot, ReplicaProbeResult Result)>>(candidates.Length);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        for (var i = 0; i < candidates.Length; i++)
        {
            if (!candidates[i])
                continue;

            probes.Add(SendAsync(gateway, (members[i], i), header, batch, budget.Timeout, (election, leader.VotingConfiguration), (cancellationToken, linked.Token)));
        }

        var pending = new List<Task<(int Slot, ReplicaProbeResult Result)>>(probes);
        var answers = 0;
        var voters = budget.AlreadyAnswered;
        while (pending.Count > 0 && !budget.IsComplete(answers, voters))
        {
            var finished = await Task.WhenAny(pending).ConfigureAwait(false);
            _ = pending.Remove(finished);
            if (finished.IsFaulted)
                break;

            if (finished.IsCompletedSuccessfully && await finished.ConfigureAwait(false) is (var slot, { Kind: ReplicaProbeKind.Accepted or ReplicaProbeKind.LogMismatch }))
            {
                answers++;
                voters |= 1UL << slot;
            }
        }

        // Probes given up are canceled and awaited, so none outlives the call; a faulted one rethrows here.
        await linked.CancelAsync().ConfigureAwait(false);
        var probed = await Task.WhenAll(probes).ConfigureAwait(false);
        foreach (var (slot, result) in probed)
            results[slot] = result;

        return results;
    }

    /// <summary>Records a completed probe reply as contact or observes the term it returned, independently of the rest of the round.</summary>
    /// <param name="election">The election state of the group.</param>
    /// <param name="replicaIndex">The slot of the replying follower.</param>
    /// <param name="requestTerm">The leader term in the probe request.</param>
    /// <param name="reply">The reply from the follower.</param>
    /// <param name="configuration">The configuration of the leader that sent the probe.</param>
    internal static void RecordReply(ReplicaGroupState election, int replicaIndex, ulong requestTerm, in FollowerLogAppendResult reply, ReplicaVotingRecord? configuration = null)
    {
        if (reply.ShowsLeader(requestTerm))
            _ = election.RecordFollowerContact(replicaIndex, reply.CurrentTerm, requestTerm, configuration);
        else
            election.ObserveHigherTerm(reply.CurrentTerm);
    }

    /// <summary>
    /// Takes every ready follower slot out of the write quorum and clears the progress of every follower slot, so it counts again only after a probe or a catch-up session
    /// verifies it.
    /// </summary>
    /// <param name="eligibility">Participation gates of the owned group.</param>
    /// <param name="leaderReplicaIndex">Zero-based slot of the leader, which stays as it is.</param>
    /// <remarks>
    /// A new coordinator starts every slot at the commit index. A follower can stay ready behind it: a slower follower is not demoted,
    /// and a failure of its append that the retired coordinator never observed (a call that hangs past its cancellation) is lost.
    /// </remarks>
    internal static void UnverifyFollowers(ReplicaEligibility eligibility, int leaderReplicaIndex)
    {
        ArgumentNullException.ThrowIfNull(eligibility);

        var slots = new ReplicaSlots(leaderReplicaIndex);
        for (var i = 0; i < eligibility.ReplicaCount; i++)
        {
            if (slots.IsFollower(i))
                eligibility.Forget(i);
        }
    }

    /// <summary>Applies a probe verdict to one follower slot.</summary>
    /// <param name="eligibility">Participation gates of the owned group.</param>
    /// <param name="replicaIndex">Zero-based follower slot.</param>
    /// <param name="result">Probe outcome.</param>
    /// <param name="leader">Leader log status the probe was built from.</param>
    /// <param name="fingerprint">Replica identity fingerprint.</param>
    /// <param name="generation">Static configuration generation.</param>
    /// <param name="coordinator">Running coordinator whose quorum must be re-based before the slot may count, or <see langword="null" /> before it exists.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="result" /> carries an unsupported verdict.</exception>
    private static void Apply(
        ReplicaEligibility eligibility,
        int replicaIndex,
        in ReplicaProbeResult result,
        in FollowerLogStatus leader,
        ReadOnlyMemory<byte> fingerprint,
        ulong generation,
        ReplicaCommitCoordinator? coordinator)
    {
        ArgumentNullException.ThrowIfNull(eligibility);
        switch (result.Kind)
        {
            case ReplicaProbeKind.Accepted when result.LastLogIndex == leader.LastLogIndex:
                var expected = TailProgress(in leader, fingerprint, generation);

                // Order matters: the quorum match index must be raised before the slot can count.
                coordinator?.AdmitReplica(replicaIndex, leader.LastLogIndex);
                _ = eligibility.TryMarkReady(replicaIndex, in expected);
                return;
            case ReplicaProbeKind.Accepted:
                MarkCatchingUp(eligibility, replicaIndex, leader.LastLogIndex, fingerprint, generation);
                return;
            case ReplicaProbeKind.LogMismatch:
            case ReplicaProbeKind.Incomplete:
            case ReplicaProbeKind.Unseeded:
                MarkCatchingUp(eligibility, replicaIndex, 0UL, fingerprint, generation);
                return;
            case ReplicaProbeKind.Unreachable:
            case ReplicaProbeKind.Refused:
                return;
            default:
                throw new ArgumentOutOfRangeException(nameof(result), result.Kind, "Unsupported probe outcome.");
        }
    }

    private static ReplicaProbeResult Classify(ulong requestTerm, in FollowerLogAppendResult response) => response.HasForeignLogTerm(requestTerm)
        ? new ReplicaProbeResult(ReplicaProbeKind.Refused, 0)
        : (response.Success, response.RefusalCode) switch
        {
            (true, _) => new ReplicaProbeResult(ReplicaProbeKind.Accepted, response.LastLogIndex),
            (false, RefusalCodes.LogMismatch) => new ReplicaProbeResult(ReplicaProbeKind.LogMismatch, response.LastLogIndex),
            (false, RefusalCodes.Incomplete) => new ReplicaProbeResult(ReplicaProbeKind.Incomplete, 0),
            (false, RefusalCodes.Unseeded) => new ReplicaProbeResult(ReplicaProbeKind.Unseeded, 0),
            _ => new ReplicaProbeResult(ReplicaProbeKind.Refused, 0),
        };

    /// <summary>Marks a follower slot catching up, never ready.</summary>
    /// <param name="eligibility">Participation gates of the owned group.</param>
    /// <param name="replicaIndex">Zero-based follower slot.</param>
    /// <param name="verified">The prefix the probe verified; zero when it verified none.</param>
    /// <param name="fingerprint">Replica identity fingerprint.</param>
    /// <param name="generation">Static configuration generation.</param>
    /// <remarks>
    /// Behind, ahead, diverged or incomplete: never ready. Only a prefix an accepted probe verified is recorded as progress; a reported last index that may hold divergent
    /// entries must not become a monotonic floor.
    /// </remarks>
    private static void MarkCatchingUp(ReplicaEligibility eligibility, int replicaIndex, ulong verified, ReadOnlyMemory<byte> fingerprint, ulong generation)
    {
        var hint = new ReplicaProgress(verified + 1, verified, 0, 0, fingerprint, generation);
        _ = eligibility.TryMarkCatchingUp(replicaIndex, in hint);
    }

    private static async Task<(int Slot, ReplicaProbeResult Result)> SendAsync(
        IReplicaRpcGateway gateway,
        (string NodeId, int Slot) target,
        ReplicaRpcHeader header,
        FollowerBatch batch,
        TimeSpan timeout,
        (ReplicaGroupState? Election, ReplicaVotingRecord? Voting) observer,
        (CancellationToken Caller, CancellationToken GiveUp) cancellation)
    {
        using var bounded = CancellationTokenSource.CreateLinkedTokenSource(cancellation.GiveUp);
        bounded.CancelAfter(timeout);
        FollowerLogAppendResult response;
        try
        {
            response = await gateway.AppendEntriesAsync(target.NodeId, header, batch, bounded.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!cancellation.Caller.IsCancellationRequested)
        {
            return (target.Slot, new ReplicaProbeResult(ReplicaProbeKind.Unreachable, 0));
        }
        catch (Exception exception) when (exception is ServerCallException or IOException or HttpRequestException or TimeoutException or InvalidOperationException)
        {
            // A dead or slow follower is not a fault of the leader: the slot simply stays out of the quorum.
            return (target.Slot, new ReplicaProbeResult(ReplicaProbeKind.Unreachable, 0));
        }

        if (observer.Election is { } election)
            RecordReply(election, target.Slot, header.Term, in response, observer.Voting);

        return (target.Slot, Classify(header.Term, in response));
    }

    private static ReplicaProgress TailProgress(in FollowerLogStatus leader, ReadOnlyMemory<byte> fingerprint, ulong generation) => new(
        leader.LastLogIndex + 1,
        leader.LastLogIndex,
        leader.CommitIndex,
        leader.LastLogTerm,
        fingerprint,
        generation);
}
