extern alias Sdk;

using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using CacheSdk = Sdk::Squirix;

namespace Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;

/// <summary>Verifies a single direct native request and no owner forwarding across separately hosted nodes.</summary>
internal static class DynamicRouteMetrics
{
    /// <summary>Collects one sample concurrently, completing only after every live node replies.</summary>
    /// <typeparam name="T">Node handle.</typeparam>
    /// <param name="nodes">Cluster members.</param>
    /// <param name="offline">Stopped process to exclude by identity.</param>
    /// <param name="read">Reads one metrics endpoint.</param>
    /// <param name="token">Sample cancellation.</param>
    internal static Task<string[]> CollectAsync<T>(T[] nodes, T? offline, Func<T, CancellationToken, Task<string>> read, CancellationToken token)
        where T : class
    {
        var pending = new List<Task<string>>(nodes.Length);
        foreach (var node in nodes)
        {
            if (!ReferenceEquals(node, offline))
                pending.Add(read(node, token));
        }

        return Task.WhenAll(pending);
    }

    internal static async Task<int> FindMetadataLeaderAsync(ServerProcess[] processes, CancellationToken token)
    {
        using var wait = CancellationTokenSource.CreateLinkedTokenSource(token);
        wait.CancelAfter(TimeSpan.FromSeconds(15));
        while (true)
        {
            for (var index = 0; index < processes.Length; index++)
            {
                var process = processes[index];
                if (await ReadAuthorityAsync(process, "cluster-catalog", wait.Token) == 1)
                    return index;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, wait.Token);
        }
    }

    internal static async Task<NativeTraffic> ReadNativeAsync(ServerProcess[] processes, ServerProcess? offline, CancellationToken token)
    {
        var samples = await CollectAsync(processes, offline, ReadMetricsAsync, token);
        return ReadNative(samples);
    }

    internal static NativeTraffic ReadNative(string[] samples)
    {
        var (direct, forwards) = SumNative(samples);
        var succeeded = 0L;
        var refused = 0L;
        foreach (var body in samples)
        {
            succeeded += Find(body, "squirix_native_direct_succeeded_total");
            refused += Find(body, "squirix_native_direct_refused_total");
        }

        return new NativeTraffic(direct, forwards, succeeded, refused);
    }

    internal static async Task<RespTraffic> ReadRespTrafficAsync(ServerProcess[] processes, ServerProcess? offline, CancellationToken token)
    {
        var samples = await CollectAsync(processes, offline, ReadMetricsAsync, token);
        return SumResp(samples);
    }

    internal static async Task<(long Direct, long Forwards)> SumAsync(ServerProcess[] processes, ServerProcess? offline, CancellationToken token)
    {
        var samples = await CollectAsync(processes, offline, ReadMetricsAsync, token);
        return SumNative(samples);
    }

    internal static (long Direct, long Forwards) SumNative(string[] samples)
    {
        var direct = 0L;
        var forwards = 0L;
        foreach (var body in samples)
        {
            direct += Find(body, "squirix_native_direct_requests_total");
            forwards += Find(body, "squirix_owner_forwards_total");
        }

        return (direct, forwards);
    }

    internal static RespTraffic SumResp(string[] samples)
    {
        var requests = 0L;
        var redirects = 0L;
        var askReplies = 0L;
        var askingRequests = 0L;
        var forwards = 0L;
        foreach (var body in samples)
        {
            requests += Find(body, "squirix_resp_cluster_requests_total");
            redirects += Find(body, "squirix_resp_cluster_redirects_total");
            askReplies += Find(body, "squirix_resp_cluster_ask_replies_total");
            askingRequests += Find(body, "squirix_resp_cluster_asking_requests_total");
            forwards += Find(body, "squirix_owner_forwards_total");
        }

        return new RespTraffic(requests, redirects, forwards, askReplies, askingRequests);
    }

    internal static Task VerifyDirectReadAsync(
        ServerProcess[] processes,
        ServerProcess? offline,
        (CacheSdk.ICache<string> Cache, string Key, string Value) expected,
        CancellationToken token) => VerifyReadAsync(processes, offline, expected, (1L, 0L), token);

    internal static Task VerifyLegacyForwardAsync(ServerProcess entry, (CacheSdk.ICache<string> Cache, string Key, string Value) expected, CancellationToken token) =>
        VerifyReadAsync([entry], null, expected, (0L, 1L), token);

    internal static async Task WaitForAuthorityLossAsync((ServerProcess First, ServerProcess Second) survivors, string group, CancellationToken token)
    {
        using var wait = CancellationTokenSource.CreateLinkedTokenSource(token);
        wait.CancelAfter(TimeSpan.FromSeconds(20));
        while (true)
        {
            var first = await ReadAuthorityAsync(survivors.First, group, wait.Token);
            var second = await ReadAuthorityAsync(survivors.Second, group, wait.Token);
            if (first == 0 && second == 0)
                return;

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, wait.Token);
        }
    }

    private static long Find(string content, string instrument)
    {
        foreach (var line in content.AsSpan().EnumerateLines())
        {
            var separator = line.IndexOf(' ');
            if (separator == instrument.Length && line[..separator].SequenceEqual(instrument) && long.TryParse(
                    line[(separator + 1)..],
                    NumberStyles.None,
                    CultureInfo.InvariantCulture,
                    out var value))
                return value;
        }

        throw new InvalidOperationException($"The process did not expose {instrument}.");
    }

    private static int? FindAuthority(string content, string group)
    {
        var label = "group=\"" + group + "\"";
        foreach (var line in content.AsSpan().EnumerateLines())
        {
            var separator = line.LastIndexOf(' ');
            if (separator > 0 && line.StartsWith("squirix_replication_leader_authority{") && line[..separator].Contains(label, StringComparison.Ordinal) && int.TryParse(
                    line[(separator + 1)..],
                    NumberStyles.None,
                    CultureInfo.InvariantCulture,
                    out var authority))
                return authority;
        }

        return null;
    }

    private static async Task<int?> ReadAuthorityAsync(ServerProcess process, string group, CancellationToken token)
    {
        // The readiness probe refreshes the per-group observations, including a 503 when quorum is lost.
        using var ready = await process.HttpClient.GetAsync(new Uri(process.ManagementUri, "/health/ready"), token);
        var body = await process.HttpClient.GetStringAsync(new Uri(process.ManagementUri, "/metrics"), token);
        return FindAuthority(body, group);
    }

    private static Task<string> ReadMetricsAsync(ServerProcess process, CancellationToken token) =>
        process.HttpClient.GetStringAsync(new Uri(process.ManagementUri, "/metrics"), token);

    private static async Task VerifyReadAsync(
        ServerProcess[] processes,
        ServerProcess? offline,
        (CacheSdk.ICache<string> Cache, string Key, string Value) expected,
        (long Direct, long Forwards) difference,
        CancellationToken token)
    {
        var (directBefore, forwardsBefore) = await SumAsync(processes, offline, token);
        var read = await expected.Cache.GetValueAsync(expected.Key, token);
        _ = await Assert.That((read.Found, read.Value)).IsEqualTo((true, expected.Value));
        var (directAfter, forwardsAfter) = await SumAsync(processes, offline, token);
        _ = await Assert.That((directAfter - directBefore, forwardsAfter - forwardsBefore)).IsEqualTo(difference);
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct NativeTraffic(long Direct, long Forwards, long Succeeded, long Refused)
    {
        internal NativeTraffic Since(in NativeTraffic earlier) =>
            new(Direct - earlier.Direct, Forwards - earlier.Forwards, Succeeded - earlier.Succeeded, Refused - earlier.Refused);
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct RespTraffic(long Requests, long Redirects, long Forwards, long AskReplies, long AskingRequests)
    {
        internal RespTraffic Since(in RespTraffic before) => new(
            Requests - before.Requests,
            Redirects - before.Redirects,
            Forwards - before.Forwards,
            AskReplies - before.AskReplies,
            AskingRequests - before.AskingRequests);
    }
}
