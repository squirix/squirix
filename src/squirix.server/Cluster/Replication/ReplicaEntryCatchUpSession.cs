using System;
using System.IO;
using System.Net.Http;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Brings one follower up to the leader's last log index by sending retained leader entries through a catch-up lease.</summary>
/// <remarks>
/// The target is the leader's last index at the start, read after the sender was paused: every entry appended later waits on the
/// sender and is sent by the resumed loop in order. Each round reads one batch from the leader log under its gate and sends it as one
/// append; a log mismatch backs the next index up from the index the follower reported, and a success advances it. The session ends
/// with the empty probe at the target, which proves by Log Matching that the follower holds the leader log through it. It sends
/// nothing it cannot verify: a predecessor below the leader's retained range ends the session as
/// <see cref="ReplicaCatchUpOutcome.Compacted" />. The session reports; it touches neither eligibility nor the quorum.
/// </remarks>
[Immutable]
internal sealed class ReplicaEntryCatchUpSession
{
    private readonly IFollowerLog _leaderLog;
    private readonly string _leaderNodeId;
    private readonly ulong _leaderTerm;
    private readonly int _maxBackUps;
    private readonly long _maxBatchBytes;
    private readonly int _maxBatchEntries;

    /// <summary>Initializes a new instance of the <see cref="ReplicaEntryCatchUpSession" /> class.</summary>
    /// <param name="leaderLog">The leader log the entries are read from.</param>
    /// <param name="leaderNodeId">The leader node identity carried by every request.</param>
    /// <param name="leaderTerm">The leader term carried by every request.</param>
    /// <param name="maxBatchEntries">The most entries one request carries.</param>
    /// <param name="maxBatchBytes">The most canonical payload bytes one request carries; a single larger entry still goes out alone.</param>
    /// <param name="maxBackUps">The most log mismatches the session follows before it gives the follower up as diverged.</param>
    internal ReplicaEntryCatchUpSession(
        IFollowerLog leaderLog,
        string leaderNodeId,
        ulong leaderTerm,
        int maxBatchEntries = 64,
        long maxBatchBytes = 4 * 1024 * 1024,
        int maxBackUps = 64)
    {
        ArgumentNullException.ThrowIfNull(leaderLog);
        ArgumentException.ThrowIfNullOrWhiteSpace(leaderNodeId);
        ArgumentOutOfRangeException.ThrowIfZero(leaderTerm);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBatchEntries, 1);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBatchBytes, 1L);
        ArgumentOutOfRangeException.ThrowIfLessThan(maxBackUps, 1);

        _leaderLog = leaderLog;
        _leaderNodeId = leaderNodeId;
        _leaderTerm = leaderTerm;
        _maxBatchEntries = maxBatchEntries;
        _maxBatchBytes = maxBatchBytes;
        _maxBackUps = maxBackUps;
    }

    internal ReplicaEntryPolicy EntryPolicy { private get; init; }

    /// <summary>Runs the session over <paramref name="lease" /> until the follower holds the leader's last index or a round ends it.</summary>
    /// <param name="lease">The catch-up lease of the follower's sender; the session sends only through it.</param>
    /// <param name="cancellationToken">Cancellation token; its cancellation ends the session by throwing.</param>
    /// <returns>The outcome and what the follower is verified to hold.</returns>
    /// <exception cref="OperationCanceledException"><paramref name="cancellationToken" /> was canceled.</exception>
    internal Task<ReplicaCatchUpResult> RunAsync(ReplicaFollowerCatchUp lease, CancellationToken cancellationToken) =>
        RunCoreAsync(lease, false, int.MaxValue, cancellationToken);

    /// <summary>Copies a fixed prefix without its final confirmation, so the owner can release the sender before taking its admission gate.</summary>
    /// <param name="lease">The leased follower sender.</param>
    /// <param name="cancellationToken">The session cancellation token.</param>
    /// <returns>The copy outcome; a copied prefix is not an admission verdict.</returns>
    internal Task<ReplicaCatchUpResult> CopyPrefixAsync(ReplicaFollowerCatchUp lease, CancellationToken cancellationToken) =>
        RunCoreAsync(lease, true, int.MaxValue, cancellationToken);

    /// <summary>Bounds a finalization attempt to three requests and the supplied deadline.</summary>
    /// <param name="lease">The leased follower sender.</param>
    /// <param name="timing">The deadline duration and clock.</param>
    /// <param name="cancellationToken">The owner cancellation token.</param>
    /// <returns>The confirmation outcome, or a yield requiring replay outside the admission gate.</returns>
    internal async Task<ReplicaCatchUpResult> FinalizeAsync(ReplicaFollowerCatchUp lease, (TimeSpan Budget, TimeProvider Clock) timing, CancellationToken cancellationToken)
    {
        using var deadline = new CancellationTokenSource(timing.Budget, timing.Clock);
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, deadline.Token);
        try
        {
            return await RunCoreAsync(lease, false, 3, linked.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            return new ReplicaCatchUpResult(ReplicaCatchUpOutcome.Yielded, 0, 0, 0, 0, 0);
        }
    }

    /// <summary>Maps a failed send to the outcome that ends the session, or rethrows a cancellation the caller requested.</summary>
    /// <param name="lease">The lease the request went through.</param>
    /// <param name="exception">The failure.</param>
    /// <param name="cancellationToken">The session token.</param>
    /// <returns>The outcome, or <see langword="null" /> when the failure is not one of the session's.</returns>
    private static ReplicaCatchUpOutcome? Classify(ReplicaFollowerCatchUp lease, Exception exception, CancellationToken cancellationToken) => exception switch
    {
        OperationCanceledException when cancellationToken.IsCancellationRequested => null,
        OperationCanceledException => lease.IsClosed ? ReplicaCatchUpOutcome.Aborted : ReplicaCatchUpOutcome.Unreachable,
        ObjectDisposedException => ReplicaCatchUpOutcome.Aborted,
        ServerCallException or IOException or HttpRequestException or TimeoutException or InvalidOperationException => ReplicaCatchUpOutcome.Unreachable,
        _ => null,
    };

    /// <summary>Maps a refusal that is neither a log mismatch nor a stale term to the outcome that ends the session.</summary>
    /// <param name="refusalCode">The refusal code of the follower.</param>
    /// <returns>
    /// <see cref="ReplicaCatchUpOutcome.Incomplete" /> for an incomplete copy, <see cref="ReplicaCatchUpOutcome.Unseeded" /> for a copy that lost its disk,
    /// otherwise <see cref="ReplicaCatchUpOutcome.Refused" />.
    /// </returns>
    private static ReplicaCatchUpOutcome RefusedOutcome(string? refusalCode) => refusalCode switch
    {
        RefusalCodes.Incomplete => ReplicaCatchUpOutcome.Incomplete,
        RefusalCodes.Unseeded => ReplicaCatchUpOutcome.Unseeded,
        _ => ReplicaCatchUpOutcome.Refused,
    };

    private async Task<ReplicaCatchUpResult> RunCoreAsync(ReplicaFollowerCatchUp lease, bool copyOnly, int maxRounds, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(lease);

        var target = (await _leaderLog.GetStatusAsync(cancellationToken).ConfigureAwait(false)).LastLogIndex;
        var state = new Progress(target + 1UL);
        for (var round = 0; round < maxRounds; round++)
        {
            if (copyOnly && round > 0 && state.Next > target)
                return state.End(ReplicaCatchUpOutcome.PrefixCopied);
            if (await RoundAsync(lease, state, target, cancellationToken).ConfigureAwait(false) is { } outcome)
                return state.End(outcome);
        }

        return state.End(ReplicaCatchUpOutcome.Yielded);
    }

    /// <summary>Applies the follower's answer: advances on a success, backs up on a log mismatch, ends on any other refusal.</summary>
    /// <param name="lease">The lease, told what the follower now holds.</param>
    /// <param name="state">The session position.</param>
    /// <param name="read">The leader read the request was built from.</param>
    /// <param name="result">The follower's answer.</param>
    /// <param name="termStart">The start of the mismatched retained term run, or the current next index when no jump is available.</param>
    /// <returns>The outcome that ends the session, or <see langword="null" /> to run another round.</returns>
    private ReplicaCatchUpOutcome? Apply(
        ReplicaFollowerCatchUp lease,
        Progress state,
        in FollowerLogEntriesRead read,
        in FollowerLogAppendResult result,
        ulong termStart)
    {
        if (result.Success)
        {
            var sent = read.Entries;
            if (sent.Count == 0 && result.LastLogIndex != read.PrevLogIndex)
                return ReplicaCatchUpOutcome.Diverged;

            if (sent.Count == 0)
                state.Advance(read.PrevLogIndex, read.PrevLogTerm, 0);
            else
                state.Advance(sent[^1].LogIndex, sent[^1].Term, sent.Count);

            lease.MarkHeld(state.HeldThrough);
            return sent.Count == 0 ? ReplicaCatchUpOutcome.CaughtUp : null;
        }

        switch (result.RefusalCode)
        {
            case RefusalCodes.LogMismatch:
                var candidate = Math.Min(ReplicaRepairPlanner.BackUpNextIndex(state.Next, result.LastLogIndex), termStart);
                if (candidate >= state.Next || ++state.BackUps > _maxBackUps)
                    return ReplicaCatchUpOutcome.Diverged;

                state.Next = candidate;
                return null;
            case RefusalCodes.StaleTerm:
                state.FollowerTerm = result.CurrentTerm;
                return ReplicaCatchUpOutcome.StaleTerm;
            default:
                return RefusedOutcome(result.RefusalCode);
        }
    }

    /// <summary>Runs one round: one gated read of the leader log and one append through the lease.</summary>
    /// <param name="lease">The lease.</param>
    /// <param name="state">The session position.</param>
    /// <param name="target">The last index the session sends.</param>
    /// <param name="cancellationToken">The session token.</param>
    /// <returns>The outcome that ends the session, or <see langword="null" /> to run another round.</returns>
    private async Task<ReplicaCatchUpOutcome?> RoundAsync(ReplicaFollowerCatchUp lease, Progress state, ulong target, CancellationToken cancellationToken)
    {
        FollowerLogEntriesRead read;
        try
        {
            // Past the target the read carries nothing: the empty probe at the target ends the session.
            var maxCount = state.Next > target ? 0 : int.CreateChecked(Math.Min(ulong.CreateChecked(_maxBatchEntries), target - state.Next + 1));
            read = await _leaderLog.ReadEntriesAsync(state.Next, maxCount, cancellationToken, _maxBatchBytes).ConfigureAwait(false);
        }
        catch (InvalidDataException)
        {
            return ReplicaCatchUpOutcome.Corrupt;
        }

        if (!read.Retained)
            return read.PrevLogIndex > read.LastLogIndex ? ReplicaCatchUpOutcome.Diverged : ReplicaCatchUpOutcome.Compacted;

        var groupId = EntryPolicy.IsDynamic ? _leaderLog.GroupId : string.Empty;
        for (var i = 0; i < read.Entries.Count; i++)
        {
            var entry = read.Entries[i];
            if (!EntryPolicy.IsWellFormed(groupId, in entry))
                return ReplicaCatchUpOutcome.Corrupt;
        }

        var batch = new FollowerBatch(read.Entries, _leaderNodeId, _leaderTerm, read.PrevLogIndex, read.PrevLogTerm, read.CommitIndex);
        state.Rounds++;
        FollowerLogAppendResult result;
        try
        {
            result = await lease.SendAsync(in batch, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (Classify(lease, exception, cancellationToken) is { } outcome)
        {
            return outcome;
        }

        var termStart = !result.Success && read.PrevLogIndex > 0UL && string.Equals(result.RefusalCode, RefusalCodes.LogMismatch, StringComparison.Ordinal) && result.LastLogIndex >= read.PrevLogIndex
            ? await _leaderLog.GetTermStartAsync(read.PrevLogIndex, cancellationToken).ConfigureAwait(false)
            : state.Next;
        return Apply(lease, state, in read, in result, termStart);
    }

    /// <summary>The position of one running session.</summary>
    private sealed class Progress
    {
        internal Progress(ulong next)
        {
            Next = next;
        }

        internal int BackUps { get; set; }

        internal ulong FollowerTerm { private get; set; }

        internal ulong HeldThrough { get; private set; }

        internal ulong Next { get; set; }

        internal int Rounds { get; set; }

        private int EntriesSent { get; set; }

        private ulong HeldTerm { get; set; }

        internal void Advance(ulong heldThrough, ulong heldTerm, int entriesSent)
        {
            HeldThrough = heldThrough;
            HeldTerm = heldTerm;
            Next = heldThrough + 1UL;
            EntriesSent += entriesSent;
        }

        internal ReplicaCatchUpResult End(ReplicaCatchUpOutcome outcome) => new(outcome, HeldThrough, HeldTerm, FollowerTerm, EntriesSent, Rounds);
    }
}
