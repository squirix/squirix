using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using StackExchange.Redis;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies measurement retries only explicit slot refusals.</summary>
public sealed class DynamicRespSamplingTests
{
    /// <summary>Counts a definite refusal before the successful sample.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task DefiniteRefusalIsCountedBeforeSuccess(CancellationToken token)
    {
        var command = new Command(RedisErrorKind.TryAgain, "TRYAGAIN Range transfer or election in progress");
        var (_, refusals) = await RespCommandTiming.MeasureCommandAsync(command, static (state, _) => state.ExecuteAsync(), token);

        _ = await Assert.That((refusals, command.Calls)).IsEqualTo((1, 2));
    }

    /// <summary>A missing node response invalidates the whole sample even if all other counters are present.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task FailedScrapeCannotProducePartialTraffic(CancellationToken token)
    {
        var slow = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        Task<string>[] replies = [Task.FromException<string>(new InvalidOperationException("unavailable")), slow.Task];
        var sample = DynamicRouteMetrics.CollectAsync(replies, null, static (reply, _) => reply, token);
        _ = await Assert.That(sample.IsCompleted).IsFalse();
        slow.SetResult(Metrics(1));
        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(sample, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).IsEqualTo("unavailable");
    }

    /// <summary>A successful read after two refusals still consumes three direct attempts.</summary>
    [Test]
    public async Task NativeRetriesRemainVisible()
    {
        var first = Metrics(1) + "\nsquirix_native_direct_succeeded_total 4\nsquirix_native_direct_refused_total 2";
        const string second = "squirix_native_direct_requests_total 3\nsquirix_owner_forwards_total 0\nsquirix_native_direct_succeeded_total 1\nsquirix_native_direct_refused_total 2";
        var before = DynamicRouteMetrics.ReadNative([first]);
        var after = DynamicRouteMetrics.ReadNative([first, second]);
        _ = await Assert.That(after.Since(in before)).IsEqualTo(new DynamicRouteMetrics.NativeTraffic(3, 0, 1, 2));
    }

    /// <summary>All five live requests start before any reply, and the final reply is required for both totals.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ParallelSampleWaitsForEveryLiveNode(CancellationToken token)
    {
        var nodes = new TaskCompletionSource<string>[6];
        for (var i = 0; i < nodes.Length; i++)
            nodes[i] = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

        var calls = 0;
        var sample = DynamicRouteMetrics.CollectAsync(
            nodes,
            nodes[2],
            (node, stopping) =>
            {
                calls++;
                return node.Task.WaitAsync(stopping);
            },
            token);
        _ = await Assert.That(calls).IsEqualTo(5);
        for (var i = nodes.Length - 1; i > 0; i--)
        {
            if (i != 2)
                nodes[i].SetResult(Metrics(i));
        }

        _ = await Assert.That(sample.IsCompleted).IsFalse();
        nodes[0].SetResult(Metrics(6));
        var responses = await sample.WaitAsync(TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(responses.Length).IsEqualTo(5);
        var traffic = DynamicRouteMetrics.SumResp(responses);
        _ = await Assert.That(traffic).IsEqualTo(new DynamicRouteMetrics.RespTraffic(19, 38, 57, 76, 95));
        _ = await Assert.That(DynamicRouteMetrics.SumNative(responses)).IsEqualTo((114L, 57L));
    }

    /// <summary>Reports an ambiguous write without issuing another command.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task UnknownWriteOutcomeIsNeverRepeated(CancellationToken token)
    {
        const string detail = "ERR commit outcome unknown";
        var command = new Command(RedisErrorKind.UnknownError, detail);
        var sample = RespCommandTiming.MeasureCommandAsync(command, static (state, _) => state.ExecuteAsync(), token);

        var failure = await NodeAsyncAssert.ThrowsAsync<RedisServerException>(sample, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That((failure.Message, command.Calls)).IsEqualTo((detail, 1));
    }

    private static string Metrics(int count) => string.Create(
        CultureInfo.InvariantCulture,
        $"squirix_resp_cluster_requests_total {count}\nsquirix_resp_cluster_redirects_total {2 * count}\nsquirix_owner_forwards_total {3 * count}\nsquirix_resp_cluster_ask_replies_total {4 * count}\nsquirix_resp_cluster_asking_requests_total {5 * count}\nsquirix_native_direct_requests_total {6 * count}");

    private sealed class Command
    {
        private readonly RedisErrorKind _kind;
        private readonly string _message;

        internal Command(RedisErrorKind kind, string message)
        {
            _kind = kind;
            _message = message;
        }

        internal int Calls { get; private set; }

        internal Task ExecuteAsync() => ++Calls == 1 ? Task.FromException(new RedisServerException(_kind, CommandFlags.None, _message)) : Task.CompletedTask;
    }
}
