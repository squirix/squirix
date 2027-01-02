using System;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Logging;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Threading;

namespace Squirix.Server.Node.Services;

/// <summary>Checks a stored deadline against observations from the voting configuration of one leader pipeline.</summary>
/// <remarks>
/// Assumes a majority of each voter set tracks UTC and the leader has a reliable elapsed-time counter.
/// A sample was taken between local send and receive. Its timestamp is a lower bound on current time.
/// Adding the full elapsed time since send gives a conservative upper bound. A vote is usable only
/// when that whole interval is on the same side of the deadline as the leader. This never grants read or write authority.
/// </remarks>
internal sealed class ReplicaExpiryQuorum
{
    private readonly Lock _gate = new();
    private readonly int _leaderSlot;
    private readonly TimeSpan _lifetime;
    private readonly Sample[] _samples;
    private readonly ulong _term;
    private readonly TimeProvider _timer;
    private readonly ReplicaVotingConfiguration _voting;
    private long _lastStamp;
    private long _lastUtc;
    private long _invalidThrough;

    internal ReplicaExpiryQuorum(ulong term, in ReplicaVotingConfiguration voting, int leaderSlot, TimeProvider timer, TimeSpan lifetime)
    {
        _term = term;
        _voting = voting;
        _leaderSlot = leaderSlot;
        _timer = timer;
        _lifetime = lifetime;
        _samples = new Sample[voting.SlotCount];
    }

    internal void Observe(int slot, in FollowerLogAppendResult reply)
    {
        if (!_voting.Contains(slot) || slot == _leaderSlot || !reply.Success || reply.CurrentTerm != _term || reply.ObservedUtcTicks <= 0 ||
            reply.ObservedUtcTicks > DateTime.MaxValue.Ticks || reply.SentTimestamp <= 0)
            return;

        lock (_gate)
        {
            var stamp = CheckClock();
            if (reply.SentTimestamp > _invalidThrough && reply.SentTimestamp > _samples[slot].Sent && reply.SentTimestamp <= stamp)
                _samples[slot] = new Sample(reply.SentTimestamp, reply.ObservedUtcTicks);
        }
    }

    /// <summary>Uses the earliest upper bound backed by both voter majorities to start a relative TTL.</summary>
    /// <remarks>A slow leader cannot shorten a new TTL. An isolated fast vote cannot stretch it beyond the sample lifetime.</remarks>
    /// <param name="now">The leader's local UTC observation.</param>
    /// <param name="logger">Reports the voting evidence on refusal.</param>
    /// <param name="group">The replica group preparing the mutation.</param>
    /// <returns>The upper endpoint of the current quorum time interval.</returns>
    /// <exception cref="ServerCallException">A recent quorum cannot bound the start time.</exception>
    internal DateTime RelativeStart(DateTime now, IServerLogger logger, string group)
    {
        if (TryBounds(ref now, null, out var earliest, out var latest, out var missing, out var stale))
            return new DateTime(long.CreateChecked(latest), DateTimeKind.Utc);

        var followers = _voting.Voters & ~(1UL << _leaderSlot);
        var evidence = (group, _term, _leaderSlot, _voting.OldVoters, _voting.NewVoters, missing & followers, stale & followers, now.Ticks, earliest, latest, _lifetime.Ticks);
        _ = Isolated.Run(
            (logger, evidence),
            static state =>
            {
                if (state.logger.IsEnabled(ServerLogLevel.Warning))
                    Events.ClockRefusal.Write(state.logger, ServerLogLevel.Warning, null, state.evidence);
            });
        throw new ServerCallException(
            FrameStatus.Unavailable,
            ServerOpContract.ExpirationPendingDetail,
            new InvalidOperationException("The voting clocks cannot bound the start of a relative expiration."))
        { RefusedBeforeAppend = true };
    }

    internal async ValueTask<NodeCacheEntry<StoredValue>> ObserveReadAsync(
        NodeCacheEntry<StoredValue> entry,
        TimeProvider clock,
        CancellationToken token,
        RangeServingPrefix? prefix = null)
    {
        var deadline = entry.ExpiresUtc!.Value;
        var observed = ReadTime(clock, deadline);
        entry = prefix?.ForDeadlineRead(entry, observed) ?? entry;
        var ahead = entry.DecisionTicks - observed.Ticks;
        if (ahead > 0)
        {
            // Before the committed start a capped duration would move the client's deadline on every read.
            // Wait once under the original request budget, then require fresh evidence and the original read fence.
            if (ahead > _lifetime.Ticks)
                throw ServerOpContract.ExpirationPending(new InvalidOperationException("The committed start exceeds the clock evidence lifetime."));

            var milliseconds = ((ahead - 1) / TimeSpan.TicksPerMillisecond) + 1;
            await Task.Delay(TimeSpan.FromMilliseconds(milliseconds), clock, token).ConfigureAwait(false);
            observed = ReadTime(clock, deadline);
            if (observed.Ticks < entry.DecisionTicks)
                throw ServerOpContract.ExpirationPending(new InvalidOperationException("The committed start is still in the future."));
        }

        return entry.WithObservation(observed);
    }

    internal void RequireAgreement(DateTime? deadline, DateTime now)
    {
        if (deadline is not { } limit)
            return;

        var expired = now >= limit;
        var votes = 1UL << _leaderSlot;
        lock (_gate)
        {
            var stamp = CheckClock();
            for (var slot = 0; slot < _samples.Length; slot++)
            {
                var sample = _samples[slot];
                if (!TryAge(sample.Sent, stamp, out var elapsed))
                    continue;

                if (expired ? sample.Utc >= limit.Ticks : sample.Utc < limit.Ticks - elapsed)
                    votes |= 1UL << slot;
            }
        }

        if (!_voting.HasQuorum(votes))
            throw ServerOpContract.ExpirationPending(new InvalidOperationException("A voter quorum could not confirm the deadline in this term."));
    }

    private DateTime ReadTime(TimeProvider clock, DateTime deadline)
    {
        var now = default(DateTime);
        if (!TryBounds(ref now, clock, out var earliest, out var latest, out _, out _) || now >= deadline || latest >= ulong.CreateChecked(deadline.Ticks))
            throw ServerOpContract.ExpirationPending(new InvalidOperationException("The voting clocks cannot bound the remaining lifetime."));

        // Inside the interval, preserve local precision across successive RPCs. Outside it, use the
        // quorum upper bound so a single skewed leader cannot lengthen the reported lifetime.
        var ticks = ulong.CreateChecked(now.Ticks);
        return ticks >= earliest && ticks <= latest ? now : new DateTime(long.CreateChecked(latest), DateTimeKind.Utc);
    }

    private bool TryBounds(ref DateTime now, TimeProvider? clock, out ulong earliest, out ulong latest, out ulong missing, out ulong stale)
    {
        Span<ulong> lower = stackalloc ulong[_samples.Length];
        Span<ulong> inverted = stackalloc ulong[_samples.Length];
        missing = 0;
        stale = 0;
        lower.Clear();
        inverted.Clear();
        lock (_gate)
        {
            var stamp = CheckClock();
            if (clock != null)
                now = clock.GetUtcNow().UtcDateTime;

            lower[_leaderSlot] = ulong.CreateChecked(now.Ticks);
            inverted[_leaderSlot] = ulong.MaxValue - lower[_leaderSlot];
            for (var slot = 0; slot < _samples.Length; slot++)
            {
                var sample = _samples[slot];
                if (!TryAge(sample.Sent, stamp, out var elapsed))
                {
                    if (sample.Sent == 0)
                        missing |= 1UL << slot;
                    else
                        stale |= 1UL << slot;
                    continue;
                }

                lower[slot] = ulong.CreateChecked(sample.Utc);
                inverted[slot] = ulong.MaxValue - ulong.CreateChecked(sample.Utc + elapsed);
            }
        }

        // CommittableIndex selects the largest value supported by a quorum. Invert the upper endpoints for the opposite order.
        earliest = _voting.CommittableIndex(lower);
        latest = ulong.MaxValue - _voting.CommittableIndex(inverted);
        return earliest != 0 && latest >= earliest && latest <= ulong.CreateChecked(DateTime.MaxValue.Ticks) && latest - earliest <= ulong.CreateChecked(_lifetime.Ticks);
    }

    private long CheckClock()
    {
        // A suspend or a UTC step can leave apparently recent monotonic samples from before the
        // discontinuity. Reject in-flight replies from that generation under the same lock.
        var stamp = _timer.GetTimestamp();
        var utc = _timer.GetUtcNow().UtcTicks;
        if (_lastStamp != 0 && (stamp < _lastStamp || Math.Abs(utc - _lastUtc - _timer.GetElapsedTime(_lastStamp, stamp).Ticks) > _lifetime.Ticks))
        {
            Array.Clear(_samples);
            _invalidThrough = stamp;
        }

        _lastStamp = stamp;
        _lastUtc = utc;
        return stamp;
    }

    private bool TryAge(long sent, long stamp, out long elapsed)
    {
        elapsed = sent > 0 && sent <= stamp ? _timer.GetElapsedTime(sent, stamp).Ticks : -1;
        return elapsed >= 0 && elapsed <= _lifetime.Ticks;
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Sample(long Sent, long Utc);

    private static class Events
    {
        internal static readonly LogEvent ClockRefusal = new(
            4089,
            nameof(ClockRefusal),
            "Replica TTL start refused before append group={Group} term={Term} leaderSlot={LeaderSlot} oldVoters={OldVoters} newVoters={NewVoters} missingMask={MissingMask} staleMask={StaleMask} leaderTicks={LeaderTicks} lowerTicks={LowerTicks} upperTicks={UpperTicks} lifetimeTicks={LifetimeTicks}");
    }
}
