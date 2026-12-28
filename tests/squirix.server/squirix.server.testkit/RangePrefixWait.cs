using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;

namespace Squirix.Server.TestKit;

/// <summary>Observes an applied local image without assuming that opening the log also finished replay.</summary>
internal static class RangePrefixWait
{
    internal static ValueTask<RangeServingPrefix> WaitForStablePrefixAsync(
        this ReplicaGroupApplier applier,
        CancellationToken token,
        ulong minimum = 0,
        bool serving = false) =>
        WaitForPrefixAsync(applier, Math.Max(minimum, applier.AppliedIndex), serving, TimeProvider.System.GetTimestamp(), token);

    internal static async ValueTask<RangeServingPrefix> WaitForRestoredPrefixAsync(
        this ReplicaGroupAppliers appliers,
        ReplicaGroupRegistry registry,
        string group,
        ulong minimum,
        CancellationToken token)
    {
        var started = TimeProvider.System.GetTimestamp();
        while (!registry.TryGetLog(group, out _))
        {
            if (!await WaitForNextPollAsync(started, token))
                throw new TimeoutException($"Replica {group} did not open its log before replay through {minimum}.");
        }

        return await WaitForPrefixAsync(appliers.For(group), minimum, false, started, token);
    }

    private static async ValueTask<RangeServingPrefix> WaitForPrefixAsync(
        ReplicaGroupApplier applier,
        ulong minimum,
        bool serving,
        long started,
        CancellationToken token)
    {
        while (true)
        {
            var prefix = serving ? applier.ServingRangePrefix : applier.RangePrefix;
            var applied = applier.AppliedIndex;
            if (prefix != null && applied >= minimum && prefix.Image.Applied.Index == applied &&
                ReferenceEquals(prefix, serving ? applier.ServingRangePrefix : applier.RangePrefix))
                return prefix;

            if (!await WaitForNextPollAsync(started, token))
            {
                throw new TimeoutException(
                    $"Replica {applier.GroupId} did not publish a stable prefix. Minimum={minimum}, applied={applied}, prefix={prefix?.Image.Applied.Index}, serving={serving}.");
            }
        }
    }

    private static async ValueTask<bool> WaitForNextPollAsync(long started, CancellationToken token)
    {
        var remaining = AsyncTestSupport.DefaultTimeout - TimeProvider.System.GetElapsedTime(started);
        if (remaining <= TimeSpan.Zero)
            return false;

        await Task.Delay(remaining < AsyncTestSupport.PollInterval ? remaining : AsyncTestSupport.PollInterval, TimeProvider.System, token);
        return true;
    }
}
