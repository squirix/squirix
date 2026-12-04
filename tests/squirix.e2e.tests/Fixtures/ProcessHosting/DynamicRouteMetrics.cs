using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Fixtures.ProcessHosting;

/// <summary>Verifies a single direct native request and no owner forwarding across separately hosted nodes.</summary>
internal static class DynamicRouteMetrics
{
    internal static Task VerifyDirectReadAsync(
        ServerProcess[] processes, ServerProcess? offline, (ICache<string> Cache, string Key, string Value) expected, CancellationToken token) =>
        VerifyReadAsync(processes, offline, expected, (1L, 0L), token);

    internal static Task VerifyLegacyForwardAsync(ServerProcess entry, (ICache<string> Cache, string Key, string Value) expected, CancellationToken token) =>
        VerifyReadAsync([entry], null, expected, (0L, 1L), token);

    internal static async Task<int> FindMetadataLeaderAsync(ServerProcess[] processes, CancellationToken token)
    {
        using var wait = CancellationTokenSource.CreateLinkedTokenSource(token);
        wait.CancelAfter(TimeSpan.FromSeconds(15));
        while (true)
        {
            for (var index = 0; index < 3; index++)
            {
                var process = processes[index];
                var body = await process.HttpClient.GetStringAsync(new Uri(process.ManagementUri, "/metrics"), wait.Token);
                if (HasMetadataAuthority(body))
                    return index;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, wait.Token);
        }
    }

    private static bool HasMetadataAuthority(string content)
    {
        foreach (var line in content.AsSpan().EnumerateLines())
        {
            if (line.StartsWith("squirix_replication_leader_authority{") && line.Contains("group=\"cluster-catalog\"", StringComparison.Ordinal) &&
                line.EndsWith(" 1"))
                return true;
        }

        return false;
    }

    private static async Task VerifyReadAsync(
        ServerProcess[] processes,
        ServerProcess? offline,
        (ICache<string> Cache, string Key, string Value) expected,
        (long Direct, long Forwards) difference,
        CancellationToken token)
    {
        var (directBefore, forwardsBefore) = await SumAsync(processes, offline, token);
        var read = await expected.Cache.GetValueAsync(expected.Key, token);
        _ = await Assert.That((read.Found, read.Value)).IsEqualTo((true, expected.Value));
        var (directAfter, forwardsAfter) = await SumAsync(processes, offline, token);
        _ = await Assert.That((directAfter - directBefore, forwardsAfter - forwardsBefore)).IsEqualTo(difference);
    }

    private static async Task<(long Direct, long Forwards)> SumAsync(ServerProcess[] processes, ServerProcess? offline, CancellationToken token)
    {
        var direct = 0L;
        var forwards = 0L;
        foreach (var process in processes)
        {
            if (ReferenceEquals(process, offline))
                continue;

            var body = await process.HttpClient.GetStringAsync(new Uri(process.ManagementUri, "/metrics"), token);
            direct += Find(body, "squirix_native_direct_requests_total");
            forwards += Find(body, "squirix_owner_forwards_total");
        }

        return (direct, forwards);
    }

    private static long Find(string content, string instrument)
    {
        foreach (var line in content.AsSpan().EnumerateLines())
        {
            var separator = line.IndexOf(' ');
            if (separator == instrument.Length && line[..separator].SequenceEqual(instrument) &&
                long.TryParse(line[(separator + 1)..], NumberStyles.None, CultureInfo.InvariantCulture, out var value))
                return value;
        }

        throw new InvalidOperationException($"The process did not expose {instrument}.");
    }
}
