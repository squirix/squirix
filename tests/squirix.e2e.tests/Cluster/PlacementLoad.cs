using System;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Transport;

namespace Squirix.E2ETests.Cluster;

/// <summary>Offers a fixed trace. Late lanes never compensate by sending a burst.</summary>
internal static class PlacementLoad
{
    internal enum Outcome : byte
    {
        /// <summary>No result was recorded.</summary>
        Missing = 0,

        /// <summary>The operation completed with the expected result.</summary>
        Success = 1,

        /// <summary>The worker could not send before its next slot.</summary>
        Missed = 2,

        /// <summary>The client reported a transport error.</summary>
        TransportFailure = 3,

        /// <summary>The write outcome could not be established.</summary>
        UnknownCommit = 4,
    }

    internal static async Task<Sample[]> RunAsync(
        PlacementSchedule schedule, ICache<string> cache, string[] keys, string value, CancellationToken token)
    {
        var samples = new Sample[schedule.Count];
        var start = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
        var lanes = new Task[schedule.Workers];
        var clock = TimeProvider.System;
        for (var lane = 0; lane < lanes.Length; lane++)
            lanes[lane] = OfferAsync(lane);

        start.SetResult(clock.GetTimestamp());
        await Task.WhenAll(lanes);
        return samples;

        async Task OfferAsync(int lane)
        {
            using var timer = OperatingSystem.IsWindows() ? new PlacementTimer() : null;
            var origin = await start.Task;
            for (var i = lane; i < schedule.Count; i += schedule.Workers)
            {
                token.ThrowIfCancellationRequested();
                var due = schedule.DueTicks(i, clock.TimestampFrequency);
                var next = i + schedule.Workers;
                var cutoff = next < schedule.Count
                    ? schedule.DueTicks(next, clock.TimestampFrequency)
                    : 150 * clock.TimestampFrequency;
                var started = await WaitUntilAsync(clock, timer, origin, due, token);
                if (started >= cutoff)
                {
                    samples[i] = new Sample(due, started, started, Outcome.Missed);
                    continue;
                }

                var outcome = await InvokeAsync(cache, keys[schedule.KeyIndex(i)], value, schedule.IsWrite(i), token);
                samples[i] = new Sample(due, started, clock.GetTimestamp() - origin, outcome);
            }
        }
    }

    private static async ValueTask<long> WaitUntilAsync(TimeProvider clock, PlacementTimer? timer, long origin, long due, CancellationToken token)
    {
        var now = clock.GetTimestamp() - origin;
        while (now < due)
        {
            var remaining = clock.GetElapsedTime(now, due);
            if (OperatingSystem.IsWindows() && timer != null)
                await timer.DelayAsync(remaining, token);
            else
                await Task.Delay(remaining < TimeSpan.FromMilliseconds(1) ? TimeSpan.FromMilliseconds(1) : remaining, clock, token);
            now = clock.GetTimestamp() - origin;
        }

        return now;
    }

    private static async ValueTask<Outcome> InvokeAsync(
        ICache<string> cache, string key, string value, bool write, CancellationToken token)
    {
        try
        {
            if (write)
            {
                await cache.SetAsync(key, value, cancellationToken: token);
            }
            else
            {
                var read = await cache.GetValueAsync(key, token);
                if (!read.Found || !string.Equals(read.Value, value, StringComparison.Ordinal))
                    throw new InvalidDataException("Foreground read lost or changed a seeded value.");
            }

            return Outcome.Success;
        }
        catch (SquirixTransportException)
        {
            token.ThrowIfCancellationRequested();
            return Outcome.TransportFailure;
        }
        catch (CommitOutcomeUnknownException) when (write)
        {
            token.ThrowIfCancellationRequested();
            return Outcome.UnknownCommit;
        }
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct Sample(long Due, long Started, long Completed, Outcome Result);
}
