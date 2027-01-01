using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.Testing;
using Squirix.TestKit;
using Squirix.Transport;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Protects versioned point routing from inconsistent cluster, epoch and term changes.</summary>
public sealed partial class NativeClusterTopologyTests
{
    private const string Cluster = "00000000000000000000000000000001";
    private const string First = "https://localhost:55212/";
    private const string InitialAttempt = "00000000000000000000000000000006";
    private const string NextAttempt = "00000000000000000000000000000007";

    private const string Parent = "00000000000000000000000000000004";
    private const string Second = "https://localhost:55213/";
    private const string Source = "00000000000000000000000000000002";
    private const string Successor = "00000000000000000000000000000005";
    private const string Target = "00000000000000000000000000000003";

    /// <summary>A blocked position fences its own group while a different group reports its own error.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task BatchKeepsOwnerOrderAndIndependentErrors(CancellationToken token)
    {
        const string left = "{foo}entry";
        const string right = "{bar}entry";
        var map = Describe(Source, 3, 4);
        var cut = Boundary(Math.Max(RangePartitioner.Hash(left), RangePartitioner.Hash(right)));
        map.Ranges[0].End = cut;
        map.Ranges.Add(new ClusterTopologyRange { RangeId = Successor, Start = cut, End = new byte[] { 1 }, GroupId = Target, Epoch = 3 });
        var topology = NativeClusterTopology.Parse(map);
        _ = await Assert.That(topology.GroupFor(left)).IsNotEqualTo(topology.GroupFor(right));
        var items = new (string Key, int Value)[] { (left, 1), (right, 2), (left, 3) };
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var independent = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var repeated = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        Exception failure = new InvalidOperationException("Refused by independent owner.");
        var batch = RemoteBatch.RunAsync(
            items,
            static item => item.Key,
            static (state, _) => ValueTask.FromResult<NativeClusterTopology?>(state.Topology),
            (Topology: topology, Started: started, Release: release, Independent: independent, Repeated: repeated, Failure: failure),
            static async (state, item, stopping) =>
            {
                switch (item.Value)
                {
                    case 1:
                        _ = state.Started.TrySetResult();
                        await state.Release.Task.WaitAsync(stopping);
                        break;
                    case 2:
                        _ = state.Independent.TrySetResult();
                        throw state.Failure;
                    case 3:
                        _ = state.Repeated.TrySetResult();
                        break;
                    default:
                        throw new ArgumentOutOfRangeException(nameof(item));
                }

                return item.Value;
            },
            token);
        try
        {
            await Task.WhenAll(started.Task, independent.Task).WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(repeated.Task.IsCompleted).IsFalse();
        }
        finally
        {
            _ = release.TrySetResult();
        }

        var replies = await batch;
        _ = await Assert.That(replies.Count).IsEqualTo(3);
        _ = await Assert.That((replies[0].Succeeded, replies[0].Result)).IsEqualTo((true, 1));
        _ = await Assert.That(replies[1].Succeeded).IsFalse();
        _ = await Assert.That(replies[1].Error).IsSameReferenceAs(failure);
        _ = await Assert.That((replies[2].Succeeded, replies[2].Result)).IsEqualTo((true, 3));
    }

    /// <summary>Failed connections to a stopped leader must leave room for discovery after the election.</summary>
    /// <param name="elect">Whether discovery eventually reports a new term.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ReadSurvivesStaleLeaderUntilElection(bool elect, CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        await using var policy = new CallPolicy(clock, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        var stale = Describe(Source, 3, 4);
        var elected = Describe(Source, 3, 5);
        elected.Groups[0].LeaderNodeId = "n2";
        await using var pool = SingleNodeClientPool.Create((_, _, _, _) => Task.FromResult<WireMessage>(stale), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), clock);
        var election = TimeSpan.FromSeconds(1);
        var started = clock.GetTimestamp();
        await using var client = ClientWithDiscovery(pool, fallback, () => elect && clock.GetElapsedTime(started) >= election ? elected : stale);
        var refused = 0;
        var operation = client.ExecuteAsync(
            "before",
            (_, _, options) =>
            {
                if (options.Direct?.Term == 4)
                {
                    refused++;
                    throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "Binary connection closed."))
                    {
                        FailedBeforeSubmission = true,
                    };
                }

                return ValueTask.FromResult(options.Direct!.Value.Term);
            },
            0,
            token,
            true).AsTask();

        while (!operation.IsCompleted && clock.GetElapsedTime(started) < CallPolicyDefaults.OperationDeadline)
            clock.Advance(TimeSpan.FromMilliseconds(10));

        if (elect)
        {
            _ = await Assert.That(await operation.WaitAsync(TimeSpan.FromSeconds(2), TimeProvider.System, token)).IsEqualTo(5UL);
        }
        else
        {
            var failure = await AsyncAssert.ThrowsAsync<SquirixTransportException, ulong>(new ValueTask<ulong>(operation), TimeSpan.FromSeconds(2), TimeProvider.System, token);
            _ = await Assert.That(failure.FailedBeforeSubmission).IsTrue();
        }

        _ = await Assert.That(refused).IsGreaterThan(0);
        _ = await Assert.That(clock.GetElapsedTime(started) <= RpcAttemptTimeout.PerAttempt).IsTrue();
    }

    /// <summary>An invalid final key fails before resolving the topology or running any mutation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task BatchValidatesAllKeysBeforeSending(CancellationToken token)
    {
        var activity = new List<string>();
        var batch = RemoteBatch.RunAsync(
            ["valid", string.Empty],
            static key => key,
            static (calls, _) =>
            {
                calls.Add("topology");
                return ValueTask.FromResult<NativeClusterTopology?>(null);
            },
            activity,
            static (calls, key, _) =>
            {
                calls.Add(key);
                return Task.FromResult(true);
            },
            token);

        _ = await AsyncAssert.ThrowsAsync<ArgumentException, IReadOnlyList<CacheBatchItemResult<bool>>>(
            new ValueTask<IReadOnlyList<CacheBatchItemResult<bool>>>(batch),
            TimeSpan.Zero,
            TimeProvider.System,
            token);
        _ = await Assert.That(activity).IsEmpty();
    }

    /// <summary>Discovery expiration and caller cancellation remain distinguishable even for queued refreshes.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task DiscoveryDeadlineIsNotCallerCancellation(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var policy = new CallPolicy(clock, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(
            async (_, _, _, options) =>
            {
                _ = entered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, clock, options.CancellationToken);
                return Describe(Source, 3, 4);
            },
            policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), clock);
        await using var client = new NativeClusterClient(pool, fallback, null, null);
        using var caller = new CancellationTokenSource();
        var bound = TimeSpan.FromSeconds(2);
        var active = client.ExecuteAsync("key", static (_, _, _) => ValueTask.FromResult(true), 0, token);
        await entered.Task.WaitAsync(bound, TimeProvider.System, token);
        var canceled = client.ExecuteAsync("key", static (_, _, _) => ValueTask.FromResult(true), 0, caller.Token);
        await caller.CancelAsync();
        _ = await AsyncAssert.ThrowsAnyAsync<OperationCanceledException, bool>(canceled, bound, TimeProvider.System, token);
        var queued = client.ExecuteAsync("key", static (_, _, _) => ValueTask.FromResult(true), 0, token);
        clock.Advance(CallPolicyDefaults.OperationDeadline);
        var first = await AsyncAssert.ThrowsAsync<SquirixTransportException, bool>(active, bound, TimeProvider.System, token);
        var second = await AsyncAssert.ThrowsAsync<SquirixTransportException, bool>(queued, bound, TimeProvider.System, token);
        _ = await Assert.That(first.StatusCode).IsEqualTo(CacheTransportStatusCode.DeadlineExceeded);
        _ = await Assert.That(second.StatusCode).IsEqualTo(CacheTransportStatusCode.DeadlineExceeded);
    }

    /// <summary>Only a new committed revision can replace a known endpoint.</summary>
    [Test]
    public async Task EndpointChangesRequireNewerRevision()
    {
        var original = NativeClusterTopology.Parse(Describe(Source, 3, 4));
        var update = Describe(Source, 3, 5);
        const string replacement = "https://localhost:55821/";
        update.Nodes[0].NativeAddress = replacement;
        var equivocation = NativeClusterTopology.Parse(update);
        _ = await Assert.That(equivocation.CanReplace(original)).IsFalse();

        update.Revision = 4;
        var committed = NativeClusterTopology.Parse(update);
        _ = await Assert.That(committed.CanReplace(original)).IsTrue();
        _ = await Assert.That(committed.ContainsEndpoint(new Uri(First))).IsFalse();
        _ = await Assert.That(committed.RouteFor("key")?.Address.AbsoluteUri).IsEqualTo(replacement);
    }

    /// <summary>A temporary fence can reject either hop without consuming a mutation or promoting an ASK route.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task FrozenTargetRestartsAtPublishedAttempt(CancellationToken token)
    {
        const string key = "key{moving}";
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(static (_, _, _, _) => Task.FromResult<WireMessage>(Describe(Source, 3, 4)), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var calls = new List<ClusterDirectHint?>();
        await using var client = ClientWithDiscovery(pool, fallback, () => calls.Count < 2 ? DescribeRange() : Moving(key, 5));
        var redirect = Ask(key, 5);
        var result = await client.ExecuteAsync(
            key,
            static (_, state, options) =>
            {
                state.Calls.Add(options.Direct);
                return state.Calls.Count switch
                {
                    1 or 3 => throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.Retry)),
                    2 or 4 => throw new SquirixTransportException(
                        new CallStatus(CacheTransportStatusCode.FailedPrecondition, ClusterNativeRedirect.Detail, Redirect: state.Redirect)),
                    _ => ValueTask.FromResult(options.Direct),
                };
            },
            (Calls: calls, Redirect: redirect),
            token);
        var stable = Hint(key, Source, 4);
        _ = await Assert.That(calls.Count).IsEqualTo(5);
        _ = await Assert.That((calls[0], calls[1], calls[2], calls[3], result)).IsEqualTo((stable, stable, redirect.Hint, Hint(key, Target, 5, InitialAttempt), redirect.Hint));
    }

    /// <summary>One group without a visible leader cannot block a newer route for another group.</summary>
    [Test]
    public async Task LeaderlessGroupDoesNotBlockOtherRoutes()
    {
        var established = NativeClusterTopology.Parse(Describe(Source, 3, 4));
        var report = Describe(Target, 4, 5);
        report.Groups[0].LeaderNodeId = string.Empty;
        report.Groups[0].LeaderTerm = 0;
        var candidate = NativeClusterTopology.Parse(report);
        _ = await Assert.That(candidate.CanReplace(established)).IsTrue();
        var accepted = candidate.RetainTermBounds(established);
        _ = await Assert.That(accepted.RouteFor("key")?.Address.AbsoluteUri).IsEqualTo(Second);

        var staleSource = Describe(Target, 4, 5);
        staleSource.Groups[0].LeaderTerm = 3;
        _ = await Assert.That(NativeClusterTopology.Parse(staleSource).CanReplace(accepted)).IsFalse();
        staleSource.Groups[0].LeaderTerm = 4;
        _ = await Assert.That(NativeClusterTopology.Parse(staleSource).CanReplace(accepted)).IsTrue();
    }

    /// <summary>A leaderless owner must wait for a committed overlay before calling another group.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task LeaderlessOwnerRequiresPublishedAttempt(CancellationToken token)
    {
        const string key = "key{leaderless}";
        var report = Describe(Source, 3, 7);
        report.Groups[0].LeaderNodeId = string.Empty;
        report.Groups[0].LeaderTerm = 0;
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(
            (operation, _, _, _) => operation == BinaryOperation.ClusterTopology
                ? Task.FromResult<WireMessage>(report)
                : throw new InvalidOperationException("Unexpected discovery request."),
            policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var published = Moving(key, 7);
        published.Groups[0].LeaderNodeId = string.Empty;
        published.Groups[0].LeaderTerm = 0;
        await using var client = ClientWithDiscovery(pool, fallback, () => published);
        var initial = await client.GetBatchTopologyAsync(token);
        _ = await Assert.That(initial!.GroupFor(key)).IsEqualTo(Source);
        _ = await Assert.That(initial.RouteFor(key)).IsNull();
        var redirect = Ask(key, 7);
        var (attempts, result) = await RedirectOnceAsync(client, key, redirect, token);
        _ = await Assert.That(attempts.Count).IsEqualTo(2);
        _ = await Assert.That(attempts[0].Hint).IsEqualTo(Hint(key, Target, 7, InitialAttempt));
        _ = await Assert.That(attempts[0].Client).IsSameReferenceAs(attempts[1].Client);
        _ = await Assert.That(result).IsEqualTo(redirect.Hint);
        var cached = await client.GetBatchTopologyAsync(token);
        _ = await Assert.That(cached!.GroupFor(key)).IsEqualTo(Target);
        _ = await Assert.That(cached.RouteFor(key)?.Hint).IsEqualTo(attempts[0].Hint);
        _ = await Assert.That(cached.LeaderFor(Source)).IsNull();
    }

    /// <summary>A long fence leaves room for a redirect at cutover but cannot hold a call indefinitely.</summary>
    /// <param name="release">Whether the transfer completes after five refusals.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task LongFencePreservesCutoverRetry(bool release, CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        const string key = "key{moving}";
        var redirect = Ask(key, 5);
        await using var policy = new CallPolicy(clock, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(static (_, _, _, _) => Task.FromResult<WireMessage>(Describe(Source, 3, 4)), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), clock);
        var calls = 0;
        await using var client = ClientWithDiscovery(pool, fallback, () => calls < 6 ? DescribeRange() : Moving(key, 5));
        var started = clock.GetTimestamp();
        var operation = client.ExecuteAsync(
            key,
            (_, _, options) => ++calls switch
            {
                _ when calls <= 5 || !release => throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.Retry)),
                6 => throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, ClusterNativeRedirect.Detail, Redirect: redirect)),
                _ => ValueTask.FromResult(options.Direct == redirect.Hint),
            },
            0,
            token).AsTask();

        while (!operation.IsCompleted && clock.GetElapsedTime(started) < CallPolicyDefaults.OperationDeadline)
            clock.Advance(TimeSpan.FromMilliseconds(10));

        if (release)
        {
            _ = await Assert.That(await operation.WaitAsync(TimeSpan.FromSeconds(2), TimeProvider.System, token)).IsTrue();
            _ = await Assert.That(calls).IsEqualTo(7);
        }
        else
        {
            var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, bool>(new ValueTask<bool>(operation), TimeSpan.FromSeconds(2), TimeProvider.System, token);
            _ = await Assert.That(error.Status.Detail).IsEqualTo(ClusterNativeRedirect.Retry);
            _ = await Assert.That(calls).IsGreaterThan(5);
            _ = await Assert.That(clock.GetElapsedTime(started) <= RpcAttemptTimeout.PerAttempt).IsTrue();
        }
    }

    /// <summary>A read refused during an election rechecks the new leader instead of returning an old value.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ReadRetriesAtNewLeader(CancellationToken token)
    {
        const string key = "key{moving}";
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(static (_, _, _, _) => Task.FromResult<WireMessage>(Describe(Source, 3, 4)), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var elected = Describe(Source, 3, 5);
        elected.Groups[0].LeaderNodeId = "n2";
        await using var client = ClientWithDiscovery(pool, fallback, () => elected);
        var redirect = new ClusterNativeRedirect
        {
            Address = Second,
            Hint = Hint(key, Source, 5),
        };
        var pending = new TaskCompletionSource<ClusterDirectHint?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var read = client.ExecuteAsync(
            key,
            static (_, state, options) =>
            {
                if (options.Direct?.Term != 4)
                    return ValueTask.FromResult(options.Direct);

                state.Entered.SetResult();
                return new ValueTask<ClusterDirectHint?>(state.Pending.Task);
            },
            (Entered: entered, Pending: pending),
            token,
            true);
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(2), fallback.Clock, token);
        _ = await client.ExecuteAsync(
            key,
            static (_, route, options) => options.Direct?.Term == 4
                ? throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, ClusterNativeRedirect.Detail, Redirect: route))
                : ValueTask.FromResult(true),
            redirect,
            token);
        pending.SetException(new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "peer unavailable")));
        _ = await Assert.That(await read).IsEqualTo(redirect.Hint);
    }

    /// <summary>An ASK cannot replace the first published attempt. A newer leader updates the group route.</summary>
    /// <param name="asking">Whether the destination may serve only this request.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task RedirectScopeControlsNextRequest(bool asking, CancellationToken token)
    {
        var (key, other) = RangePartitioner.Hash("key{redirect}") < RangePartitioner.Hash("other{redirect}")
            ? ("key{redirect}", "other{redirect}")
            : ("other{redirect}", "key{redirect}");
        var discoveryCount = 0;
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(
            (operation, _, _, _) => operation == BinaryOperation.ClusterTopology && ++discoveryCount == 1
                ? Task.FromResult<WireMessage>(Describe(Source, 3, 4))
                : throw new InvalidOperationException("Unexpected discovery request."),
            policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var refreshes = 0;
        await using var client = ClientWithDiscovery(
            pool,
            fallback,
            () =>
            {
                refreshes++;
                var published = Moving(key, 5);

                // Publish the target attempt without changing the source term for unrelated keys.
                published.Groups[0].LeaderTerm = 4;
                return published;
            });
        var original = await client.GetBatchTopologyAsync(token);
        var redirect = asking ? Ask(key, 5) : new ClusterNativeRedirect { Address = Second, Hint = Hint(key, Source, 5) };
        var (attempts, result) = await RedirectOnceAsync(client, key, redirect, token);
        _ = await Assert.That(attempts.Count).IsEqualTo(2);
        _ = await Assert.That(attempts[0].Hint).IsEqualTo(Hint(key, Source, 4));
        _ = await Assert.That(result).IsEqualTo(redirect.Hint);
        _ = await Assert.That(ReferenceEquals(attempts[0].Client, attempts[1].Client)).IsFalse();

        var next = await client.ExecuteAsync(other, static (endpoint, _, options) => ValueTask.FromResult((endpoint, options.Direct)), 0, token);
        var expected = asking ? attempts[0] : attempts[1];
        _ = await Assert.That(next.endpoint).IsSameReferenceAs(expected.Client);
        _ = await Assert.That(next.Direct).IsEqualTo(Hint(other, Source, asking ? 4UL : 5UL));
        var cached = await client.GetBatchTopologyAsync(token);
        _ = await Assert.That(ReferenceEquals(cached, original)).IsFalse();
        _ = await Assert.That(cached!.RouteFor(other)?.Address.AbsoluteUri).IsEqualTo(asking ? First : Second);
        _ = await Assert.That(cached.RouteFor(key)?.Hint).IsEqualTo(asking ? Hint(key, Target, 5, InitialAttempt) : redirect.Hint);
        _ = await Assert.That(refreshes).IsEqualTo(asking ? 1 : 0);
        _ = await Assert.That(discoveryCount).IsEqualTo(1);
    }

    /// <summary>A map that omits even the final hash is rejected as malformed.</summary>
    [Test]
    public async Task RejectsRangeCoverageGap()
    {
        var response = Describe(Source, 3, 4);
        response.Ranges[0].End = Boundary(ulong.MaxValue);
        var error = ExceptionAssert.For<SquirixTransportException>().Throws(response, static value => _ = NativeClusterTopology.Parse(value));
        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.DataLoss);
    }

    /// <summary>The same interval can advance to a new group while stale epochs and leader terms cannot replace the current view.</summary>
    [Test]
    public async Task RejectsRegressedEpochAndTerm()
    {
        var before = NativeClusterTopology.Parse(Describe(Source, 3, 4));
        var complete = NativeClusterTopology.Parse(Describe(Target, 4, 5));
        var staleTerm = NativeClusterTopology.Parse(Describe(Target, 4, 3));
        _ = await Assert.That(complete.CanReplace(before)).IsTrue();
        _ = await Assert.That(before.CanReplace(complete)).IsFalse();
        _ = await Assert.That(staleTerm.CanReplace(complete)).IsFalse();
        const string key = "moved";
        var route = complete.RouteFor(key);
        _ = await Assert.That((route?.Address.AbsoluteUri, route?.Hint)).IsEqualTo((Second, Hint(key, Target, 5, epoch: 4)));
    }

    /// <summary>A range-shaped response cannot opt into the retired discovery version.</summary>
    [Test]
    public async Task RejectsV1EvenWithCompleteCoverage()
    {
        var response = DescribeRange();
        response.Version = 1;
        response.Ranges.Clear();
        response.Ranges.Add(new ClusterTopologyRange { FirstSlot = 0, EndSlot = 16384, GroupId = Source, Epoch = 3 });
        var error = ExceptionAssert.For<SquirixTransportException>().Throws(response, static value => _ = NativeClusterTopology.Parse(value));
        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.DataLoss);
    }

    /// <summary>A stale leader repeatedly fencing a write cannot prevent discovery of a published target.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task StaleOwnerRequiresPublishedAttempt(CancellationToken token)
    {
        const string key = "key{stale}";
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(static (_, _, _, _) => Task.FromResult<WireMessage>(Describe(Source, 3, 7)), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var attempts = new List<ClusterDirectHint?>();
        await using var client = ClientWithDiscovery(pool, fallback, () => attempts.Count < 2 ? Describe(Source, 3, 7) : Moving(key, 7));
        var redirect = Ask(key, 7);
        var accepted = await client.ExecuteAsync(
            key,
            static (_, state, options) =>
            {
                state.Attempts.Add(options.Direct);
                return options.Direct switch
                {
                    { GroupId: Source } => throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.Retry)),
                    { GroupId: Target, Asking: true } when state.Attempts.Count == 3 => throw new SquirixTransportException(
                        new CallStatus(CacheTransportStatusCode.FailedPrecondition, ClusterNativeRedirect.Detail, Redirect: state.Redirect)),
                    _ => ValueTask.FromResult(options.Direct),
                };
            },
            (Attempts: attempts, Redirect: redirect),
            token);
        _ = await Assert.That(accepted).IsEqualTo(redirect.Hint);
        _ = await Assert.That(attempts.Count).IsEqualTo(4);
        _ = await Assert.That(attempts[0]).IsEqualTo(Hint(key, Source, 7));
        _ = await Assert.That(attempts[1]).IsEqualTo(Hint(key, Source, 7));
        _ = await Assert.That(attempts[2]).IsEqualTo(Hint(key, Target, 7, InitialAttempt));
        var cached = await client.GetBatchTopologyAsync(token);
        _ = await Assert.That(cached!.GroupFor(key)).IsEqualTo(Target);
        _ = await Assert.That(cached.RouteFor(key)?.Hint).IsEqualTo(attempts[2]);
    }

    /// <summary>A temporary redirect allows a current voter endpoint only for the published attempt and exact key hash.</summary>
    [Test]
    public async Task TemporaryRedirectRequiresVoter()
    {
        const string key = "redirect";
        var before = NativeClusterTopology.Parse(Describe(Source, 3, 4));
        var source = before.RouteFor(key)!.Value;
        var topology = NativeClusterTopology.Parse(Moving(key, 4));
        var redirect = Ask(key, 4);
        _ = await Assert.That(before.AcceptsRedirect(key, in source, redirect)).IsFalse();
        _ = await Assert.That(topology.AcceptsRedirect(key, in source, redirect)).IsTrue();
        _ = await Assert.That(topology.AcceptsRedirect("different", in source, redirect)).IsFalse();
        _ = await Assert.That(before.RouteFor(key)).IsEqualTo(source);
        _ = await Assert.That(topology.RouteFor(key)!.Value.Hint).IsEqualTo(Hint(key, Target, 4, InitialAttempt));
        var unadmitted = new ClusterNativeRedirect { Address = "https://localhost:55215/", Hint = Hint(key, Target, 5, NextAttempt) };
        _ = await Assert.That(topology.AcceptsRedirect(key, in source, unadmitted)).IsFalse();
    }

    /// <summary>An uncertain write after ASK cannot be sent again even if the source route is still cached.</summary>
    /// <param name="unknown">Whether the transport classified a lost commit response.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task UncertainWriteAfterAskIsNeverRetried(bool unknown, CancellationToken token)
    {
        const string key = "key{moving}";
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(static (_, _, _, _) => Task.FromResult<WireMessage>(Describe(Source, 3, 4)), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        await using var client = ClientWithDiscovery(pool, fallback, static () => Moving(key, 5));
        var redirect = Ask(key, 5);
        var sends = 0;
        var operation = client.ExecuteAsync(
            key,
            (_, _, _) => ++sends switch
            {
                1 => throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, ClusterNativeRedirect.Detail, Redirect: redirect)),
                2 when unknown => throw BinaryClientProtocol.UnknownOutcome(),
                2 => throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "connection lost")),
                _ => ValueTask.FromResult(true),
            },
            0,
            token);
        if (unknown)
            _ = await AsyncAssert.ThrowsAsync<CommitOutcomeUnknownException, bool>(operation, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        else
            _ = await AsyncAssert.ThrowsAsync<SquirixTransportException, bool>(operation, TimeSpan.FromSeconds(2), TimeProvider.System, token);

        _ = await Assert.That(sends).IsEqualTo(2);
    }

    /// <summary>A dead connection can trigger mutation rerouting only before the transport submits the request.</summary>
    /// <param name="beforeSubmission">Whether the transport proved that nothing was sent.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task WriteRequiresDefiniteNonSubmission(bool beforeSubmission, CancellationToken token)
    {
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(static (_, _, _, _) => Task.FromResult<WireMessage>(Describe(Source, 3, 4)), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var elected = Describe(Source, 3, 5);
        elected.Groups[0].LeaderNodeId = "n2";
        await using var client = ClientWithDiscovery(pool, fallback, () => elected);
        var attempts = 0;
        var operation = client.ExecuteAsync(
            "moving",
            (_, _, options) =>
            {
                attempts++;
                return options.Direct?.Term == 4
                    ? throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "Binary connection closed."))
                    {
                        FailedBeforeSubmission = beforeSubmission,
                    }
                    : ValueTask.FromResult(options.Direct!.Value.Term);
            },
            0,
            token);

        if (beforeSubmission)
            _ = await Assert.That(await operation).IsEqualTo(5UL);
        else
            _ = await AsyncAssert.ThrowsAsync<SquirixTransportException, ulong>(operation, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(attempts).IsEqualTo(beforeSubmission ? 2 : 1);
    }

    private static ClusterNativeRedirect Ask(string key, ulong term) => new() { Address = Second, Hint = Hint(key, Target, term, NextAttempt) };

    private static byte[] Boundary(ulong hash)
    {
        var bytes = GC.AllocateUninitializedArray<byte>(RangeBoundaryCodec.FiniteSize);
        return RangeBoundaryCodec.TryWrite(bytes, hash, false, out _) ? bytes : throw new InvalidOperationException();
    }

    private static NativeClusterClient ClientWithDiscovery(IClientPool pool, EndpointFailover fallback, Func<ClusterTopologyResponse> refresh) => new(pool, fallback, null, null)
    {
        EndpointFactory = uri => new BinaryCacheClient(
            uri,
            null,
            null,
            (operation, _, _, _) => operation == BinaryOperation.ClusterTopology
                ? Task.FromResult<WireMessage>(refresh())
                : throw new InvalidOperationException("Only topology refresh can use this transport.")),
    };

    private static ClusterTopologyResponse Describe(string owner, ulong epoch, ulong term)
    {
        var response = new ClusterTopologyResponse { Version = 2, ClusterId = Cluster, Revision = epoch, MapRevision = epoch };
        response.Nodes.Add(new ClusterTopologyNode { NodeId = "n1", Incarnation = "00000000000000000000000000000011", NativeAddress = First });
        response.Nodes.Add(new ClusterTopologyNode { NodeId = "n2", Incarnation = "00000000000000000000000000000012", NativeAddress = Second });
        response.Nodes.Add(new ClusterTopologyNode { NodeId = "n3", Incarnation = "00000000000000000000000000000013", NativeAddress = "https://localhost:55214/" });
        response.Groups.Add(DescribeGroup(Source, "n1", term));
        response.Groups.Add(DescribeGroup(Target, "n2", term));
        response.Ranges.Add(
            new ClusterTopologyRange
            {
                RangeId = string.Equals(owner, Source, StringComparison.Ordinal) ? Parent : Successor,
                GroupId = owner,
                Epoch = epoch,
                Start = Boundary(0),
                End = new byte[] { 1 },
            });
        if (string.Equals(owner, Target, StringComparison.Ordinal))
            response.Retired.Add(Parent);
        return response;
    }

    private static ClusterTopologyGroup DescribeGroup(string id, string leader, ulong term)
    {
        var group = new ClusterTopologyGroup { GroupId = id, LeaderNodeId = leader, LeaderTerm = term, Configuration = 1 };
        group.Voters.Add(new ClusterTopologyVoter { NodeId = "n1" });
        group.Voters.Add(new ClusterTopologyVoter { NodeId = "n2" });
        group.Voters.Add(new ClusterTopologyVoter { NodeId = "n3" });
        return group;
    }

    private static ClusterDirectHint Hint(string key, string owner, ulong term, string? attempt = null, ulong epoch = 3) => new(owner, epoch, term, attempt != null)
    {
        Range = new NativeRangeStamp(
            Guid.ParseExact(Cluster, "N"),
            Guid.Parse(epoch == 3 ? Parent : Successor),
            1,
            attempt == null ? Guid.Empty : Guid.Parse(attempt),
            RangePartitioner.Hash(key)),
    };

    private static ClusterTopologyResponse Moving(string key, ulong term)
    {
        // Discovery omits tuple suffixes. Two batches can share a hash and only the server knows the exact cut.
        var response = Describe(Source, 3, term);
        response.Revision = 5;
        foreach (var attempt in new[] { InitialAttempt, NextAttempt })
        {
            response.Overlays.Add(
                new ClusterTopologyOverlay
                {
                    Parent = Parent,
                    Target = Target,
                    Attempt = attempt,
                    ThroughHash = RangePartitioner.Hash(key),
                });
        }

        return response;
    }

    private static async Task<(List<(BinaryCacheClient Client, ClusterDirectHint? Hint)> Attempts, ClusterDirectHint? Result)> RedirectOnceAsync(
        NativeClusterClient client,
        string key,
        ClusterNativeRedirect redirect,
        CancellationToken token)
    {
        var attempts = new List<(BinaryCacheClient Client, ClusterDirectHint? Hint)>();
        var result = await client.ExecuteAsync(
            key,
            static (endpoint, state, options) =>
            {
                state.Attempts.Add((endpoint, options.Direct));
                return state.Attempts.Count == 1
                    ? throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.Detail, Redirect: state.Redirect))
                    : ValueTask.FromResult(options.Direct);
            },
            (Attempts: attempts, Redirect: redirect),
            token);
        return (attempts, result);
    }
}
