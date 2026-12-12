using System;
using System.Runtime.InteropServices;
using System.Threading;
using Squirix.Networking.Scurry;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Replication;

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
    private readonly ulong _term;
    private readonly ReplicaVotingConfiguration _voting;
    private readonly int _leaderSlot;
    private readonly TimeProvider _timer;
    private readonly TimeSpan _lifetime;
    private readonly Lock _gate = new();
    private readonly Sample[] _samples;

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
        if (!_voting.Contains(slot) || slot == _leaderSlot || !reply.Success || reply.CurrentTerm != _term ||
            reply.ObservedUtcTicks <= 0 || reply.ObservedUtcTicks > DateTime.MaxValue.Ticks || reply.SentTimestamp <= 0)
            return;

        lock (_gate)
        {
            if (reply.SentTimestamp > _samples[slot].Sent && reply.SentTimestamp <= _timer.GetTimestamp())
                _samples[slot] = new Sample(reply.SentTimestamp, reply.ObservedUtcTicks);
        }
    }

    /// <summary>Uses the earliest upper bound backed by both voter majorities to start a relative TTL.</summary>
    /// <remarks>A slow leader cannot shorten a new TTL. An isolated fast vote cannot stretch it beyond the sample lifetime.</remarks>
    /// <param name="now">The leader's local UTC observation.</param>
    /// <returns>The upper endpoint of the current quorum time interval.</returns>
    /// <exception cref="ServerCallException">A recent quorum cannot bound the start time.</exception>
    internal DateTime RelativeStart(DateTime now)
    {
        Span<ulong> lower = stackalloc ulong[_samples.Length];
        Span<ulong> inverted = stackalloc ulong[_samples.Length];
        lower.Clear();
        inverted.Clear();
        lower[_leaderSlot] = ulong.CreateChecked(now.Ticks);
        inverted[_leaderSlot] = ulong.MaxValue - lower[_leaderSlot];
        lock (_gate)
        {
            var stamp = _timer.GetTimestamp();
            for (var slot = 0; slot < _samples.Length; slot++)
            {
                var sample = _samples[slot];
                if (!TryAge(sample.Sent, stamp, out var elapsed))
                    continue;

                lower[slot] = ulong.CreateChecked(sample.Utc);
                inverted[slot] = ulong.MaxValue - ulong.CreateChecked(sample.Utc + elapsed);
            }
        }

        // CommittableIndex selects the largest value supported by a quorum. Invert the upper endpoints for the opposite order.
        var earliest = _voting.CommittableIndex(lower);
        var latest = ulong.MaxValue - _voting.CommittableIndex(inverted);
        var bounded = earliest != 0 && latest >= earliest && latest <= ulong.CreateChecked(DateTime.MaxValue.Ticks) &&
            latest - earliest <= ulong.CreateChecked(_lifetime.Ticks);
        return bounded
            ? new DateTime(long.CreateChecked(latest), DateTimeKind.Utc)
            : throw ServerOpContract.ExpirationPending(new InvalidOperationException("The voting clocks cannot bound the start of a relative expiration."));
    }

    internal void RequireAgreement(DateTime? deadline, DateTime now)
    {
        if (deadline is not { } limit)
            return;

        var expired = now >= limit;
        var votes = 1UL << _leaderSlot;
        lock (_gate)
        {
            var stamp = _timer.GetTimestamp();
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

    private bool TryAge(long sent, long stamp, out long elapsed)
    {
        elapsed = sent > 0 && sent <= stamp ? _timer.GetElapsedTime(sent, stamp).Ticks : -1;
        return elapsed >= 0 && elapsed <= _lifetime.Ticks;
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Sample(long Sent, long Utc);
}
