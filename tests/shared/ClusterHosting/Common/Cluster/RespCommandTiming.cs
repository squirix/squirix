using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using StackExchange.Redis;

namespace Squirix.Testing.ClusterHosting.Cluster;

internal static class RespCommandTiming
{
    internal static bool IsSlotRefusal(RedisServerException error) => string.Equals(error.Message, "TRYAGAIN Range transfer or election in progress", StringComparison.Ordinal);

    internal static async Task<(double Milliseconds, int Refusals)> MeasureCommandAsync<TState>(
        TState state,
        Func<TState, CancellationToken, Task> operation,
        CancellationToken token)
    {
        var refusals = 0;
        while (true)
        {
            var start = Stopwatch.GetTimestamp();
            try
            {
                await operation(state, token);
                return (Stopwatch.GetElapsedTime(start).TotalMilliseconds, refusals);
            }
            catch (RedisServerException error) when (IsSlotRefusal(error))
            {
                refusals++;
                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, token);
            }
        }
    }
}
