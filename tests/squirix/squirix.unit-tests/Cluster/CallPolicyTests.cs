using System;
using System.Collections.Concurrent;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Internal.Cluster.Observability;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.Testing;
using Squirix.TestKit;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests.Cluster;

/// <summary>Covers client <see cref="CallPolicy" /> Map* failure classification paths.</summary>
[Immutable]
public sealed class CallPolicyTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    /// <summary>The per-attempt timeout runs on the policy clock, with no real delay.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AttemptTimeoutRunsOnPolicyClock(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero));
        await using var policy = new CallPolicy(clock, TimeSpan.FromHours(1), 1, TimeSpan.Zero, TimeSpan.Zero, peer: "c-attempt-clock");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = policy.ExecuteAsync(static (signal, ct) => BlockUntilCanceledAsync(signal, ct), entered, CancellationToken.None).AsTask();
        await entered.Task.WaitAsync(Bound, TimeProvider.System, CancellationToken.None);
        var pending = !call.IsCompleted;
        clock.Advance(TimeSpan.FromHours(1));
        _ = await AsyncAssert.ThrowsAnyAsync<SquirixTransportException, int>(new ValueTask<int>(call), Bound, TimeProvider.System, cancellationToken);

        _ = await Assert.That(pending).IsTrue();
    }

    /// <summary>Rejects new calls after BeginDrain.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BeginDrainRejectsNewCallsAsync(CancellationToken cancellationToken)
    {
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(1), 1, TimeSpan.Zero, TimeSpan.Zero, peer: "c-drain");
        policy.BeginDrain();

        var ex = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(
            policy.ExecuteAsync(static (_, _) => ValueTask.FromResult(1), 0, CancellationToken.None),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(ex.StatusCode).IsEqualTo(CacheTransportStatusCode.Unavailable);
    }

    /// <summary>The operation budget expires on its own clock, with no real delay.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BudgetExpiresOnBudgetClock(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero));
        await using var policy = new CallPolicy(clock, TimeSpan.FromHours(2), 1, TimeSpan.Zero, TimeSpan.Zero, peer: "c-budget-clock");
        var budget = DeadlineBudget.Start(clock.GetUtcNow().UtcDateTime + TimeSpan.FromHours(1), clock);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var call = policy.ExecuteAsync(static (signal, ct) => BlockUntilCanceledAsync(signal, ct), entered, CancellationToken.None, budget).AsTask();
        await entered.Task.WaitAsync(Bound, TimeProvider.System, CancellationToken.None);
        var pending = !call.IsCompleted;
        clock.Advance(TimeSpan.FromHours(1));
        var ex = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(new ValueTask<int>(call), Bound, TimeProvider.System, cancellationToken);

        _ = await Assert.That(pending).IsTrue();
        _ = await Assert.That(ex.StatusCode).IsEqualTo(CacheTransportStatusCode.DeadlineExceeded);
    }

    /// <summary>Concurrent calls on one policy expire on their own operation clocks.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentBudgetsExpireIndependently(CancellationToken cancellationToken)
    {
        var initial = new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var firstClock = new FakeTimeProvider(initial);
        var secondClock = new FakeTimeProvider(initial);
        await using var policy = new CallPolicy(new FakeTimeProvider(initial), TimeSpan.FromHours(3), 1, TimeSpan.Zero, TimeSpan.Zero, peer: "c-concurrent-budgets");
        var firstBudget = DeadlineBudget.Start(initial.UtcDateTime.AddHours(1), firstClock);
        var secondBudget = DeadlineBudget.Start(initial.UtcDateTime.AddHours(2), secondClock);
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var first = StartBudgetCallAsync(policy, firstEntered, in firstBudget);
        var second = StartBudgetCallAsync(policy, secondEntered, in secondBudget);
        await Task.WhenAll(firstEntered.Task, secondEntered.Task).WaitAsync(Bound, TimeProvider.System, CancellationToken.None);

        firstClock.Advance(TimeSpan.FromHours(1));
        var firstError = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(new ValueTask<int>(first), Bound, TimeProvider.System, cancellationToken);
        var secondPending = !second.IsCompleted;
        secondClock.Advance(TimeSpan.FromHours(2));
        var secondError = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(new ValueTask<int>(second), Bound, TimeProvider.System, cancellationToken);

        _ = await Assert.That(firstError.Status.Detail).IsEqualTo("Request deadline exceeded.");
        _ = await Assert.That(secondPending).IsTrue();
        _ = await Assert.That(secondError.Status.Detail).IsEqualTo("Request deadline exceeded.");
        return;

        static Task<int> StartBudgetCallAsync(CallPolicy policy, TaskCompletionSource entered, in DeadlineBudget budget)
        {
            return policy.ExecuteAsync(static (signal, ct) => BlockUntilCanceledAsync(signal, ct), entered, CancellationToken.None, budget).AsTask();
        }
    }

    /// <summary>Distinguishes an expired connect attempt from an expired operation even before the budget clock catches up.</summary>
    /// <exception cref="InvalidOperationException">The loopback listener did not expose an IP endpoint.</exception>
    /// <param name="boundedByOperation">Whether the overall operation supplies the tighter deadline.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task ConnectTimeoutKeepsLimitingDeadline(bool boundedByOperation, CancellationToken cancellationToken)
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        if (listener.LocalEndpoint is not IPEndPoint endpoint)
            throw new InvalidOperationException("Missing loopback endpoint.");

        var uri = new UriBuilder(Uri.UriSchemeHttps, "localhost", endpoint.Port).Uri;
        await using var client = new BinaryCacheClient(uri, null, null);
        var clock = TimeProvider.System;
        var deadline = clock.GetUtcNow().UtcDateTime.AddMinutes(2);
        var budget = DeadlineBudget.Start(deadline, clock);
        await using var policy = new CallPolicy(clock, TimeSpan.FromMinutes(boundedByOperation ? 3 : 1), 1);

        // Deliver the connection timer first while leaving the policy's monotonic budget unspent.
        var call = policy.ExecuteTransportAsync(
            static (state, token, _) => state.Client.GetValueAsync(
                new GetValueAsyncRequest(),
                new BinaryCallOptions(state.Deadline, token, token, BinaryCallAlarm.DueAfter(TimeSpan.Zero))),
            (Client: client, Deadline: deadline),
            budget,
            null,
            cancellationToken);
        var failure = await AsyncAssert.ThrowsAsync<SquirixTransportException, GetValueAsyncResponse>(call, Bound, clock, cancellationToken);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(boundedByOperation ? CacheTransportStatusCode.DeadlineExceeded : CacheTransportStatusCode.Unavailable);
    }

    /// <summary>Disposal completes whether it starts before or after the final active call exits.</summary>
    /// <param name="disposeWhileActive">Whether disposal starts while the call is suspended.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DisposalCompletesAroundFinalExit(bool disposeWhileActive)
    {
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromMinutes(1), peer: "c-dispose-final-exit");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var call = StartCallAsync(policy, entered, release);
        await entered.Task.WaitAsync(Bound, TimeProvider.System, CancellationToken.None);

        if (!disposeWhileActive)
        {
            _ = release.TrySetResult();
            _ = await call.WaitAsync(Bound, TimeProvider.System, CancellationToken.None);
        }

        var disposal = policy.DisposeAsync().AsTask();
        var waitedForCall = !disposal.IsCompleted;
        _ = release.TrySetResult();
        var result = await call.WaitAsync(Bound, TimeProvider.System, CancellationToken.None);
        await disposal.WaitAsync(Bound, TimeProvider.System, CancellationToken.None);
        _ = await Assert.That(result).IsEqualTo(7);
        _ = await Assert.That(waitedForCall).IsEqualTo(disposeWhileActive);
        return;

        static Task<int> StartCallAsync(CallPolicy policy, TaskCompletionSource entered, TaskCompletionSource release)
        {
            return policy.ExecuteAsync(
                static async (gates, ct) =>
                {
                    _ = gates.Entered.TrySetResult();
                    await gates.Release.Task.WaitAsync(ct).ConfigureAwait(false);
                    return 7;
                },
                (Entered: entered, Release: release),
                CancellationToken.None).AsTask();
        }
    }

    /// <summary>
    /// Dispose racing <see cref="CallPolicy.ExecuteAsync{TState,T}" /> must never surface an
    /// <see cref="ObjectDisposedException" /> raised from SemaphoreSlim internals: the
    /// claim-then-recheck ordering makes racing callers observe disposal through the policy's own
    /// post-enter check (or the drain gate) instead of a disposed concurrency semaphore.
    /// Mirrors the server-side regression test for the same race.
    /// </summary>
    [Test]
    public async Task DisposeRacingExecuteStaysClean()
    {
        const int rounds = 64;
        const int callersPerRound = 8;

        for (var round = 0; round < rounds; round++)
        {
            await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(5), 1, TimeSpan.Zero, TimeSpan.Zero, 1, $"c-race-{round}");
            using var drained = new ManualResetEventSlim(false);
            var faults = new ConcurrentQueue<string>();

            // Every caller finishes one warm-up ExecuteAsync and parks on the start gate; opening the
            // gate once all are ready releases them together, so only the window around disposal is
            // hammered and a busy runner cannot dispose before any caller enters the race.
            var startGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Task[] callers;
            foreach (var signal in StartHammerCallers(policy, drained, faults, startGate.Task, callersPerRound, out callers))
                await signal;

            _ = startGate.TrySetResult();

            // Spin-based phase smear: burning a round-dependent number of cycles before disposing
            // walks the dispose landing point through the callers' execute loop without depending
            // on coarse OS timer resolution, covering the whole claim window over time.
            Thread.SpinWait(((round % 64) + 1) * 256);

            // ReSharper disable once DisposeOnUsingVariable — intentional mid-race disposal: the test covers dispose landing inside the execute loop.
            await policy.DisposeAsync();
            drained.Set();

            foreach (var caller in callers)
                await caller;

            _ = await Assert.That(faults.TryPeek(out var fault)).IsFalse().Because($"SemaphoreSlim disposed fault escaped to a caller: {fault}");
        }
    }

    /// <summary>Stops on non-retryable Rpc status.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ExecuteAsyncStopsNonRetryableRpcAsync(CancellationToken cancellationToken)
    {
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(1), 3, TimeSpan.Zero, TimeSpan.Zero, peer: "c-rpc-stop");
        var box = new IntBox();
        var ex = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(
            policy.ExecuteAsync(
                static (counter, cancellationToken) =>
                {
                    _ = cancellationToken;
                    _ = counter.Increment();
                    return ValueTask.FromException<int>(new SquirixTransportException(new CallStatus(CacheTransportStatusCode.InvalidArgument, "bad")));
                },
                box,
                CancellationToken.None),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(ex.StatusCode).IsEqualTo(CacheTransportStatusCode.InvalidArgument);
        _ = await Assert.That(box.Count).IsEqualTo(1);
    }

    /// <summary>The forwarded deadline never lies in the past: once the budget is spent it is the current time of the clock.</summary>
    [Test]
    public async Task ForwardDeadlineClampsOnceBudgetSpent()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var budget = DeadlineBudget.Start(clock.GetUtcNow().UtcDateTime + TimeSpan.FromHours(1), clock);
        clock.Advance(TimeSpan.FromHours(2));

        _ = await Assert.That(budget.ForwardDeadlineUtc).IsEqualTo(clock.GetUtcNow().UtcDateTime);
    }

    /// <summary>The deadline handed to gRPC is the remaining budget from the current time of the budget clock.</summary>
    [Test]
    public async Task ForwardDeadlineFollowsBudget()
    {
        var clock = new FakeTimeProvider(new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero));
        var budget = DeadlineBudget.Start(clock.GetUtcNow().UtcDateTime + TimeSpan.FromHours(1), clock);
        clock.Advance(TimeSpan.FromMinutes(10));

        var expected = clock.GetUtcNow().UtcDateTime + TimeSpan.FromMinutes(50);

        _ = await Assert.That(budget.ForwardDeadlineUtc).IsEqualTo(expected);
    }

    /// <summary>The operation budget and attempt timeout keep their own clocks and failure causes across suspension.</summary>
    /// <param name="expireBudget">Whether the overall budget expires before the attempt clock advances.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task IndependentClocksKeepTimeoutCause(bool expireBudget, CancellationToken cancellationToken)
    {
        var initial = new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero);
        var attemptClock = new FakeTimeProvider(initial);
        var budgetClock = new FakeTimeProvider(initial);
        await using var policy = new CallPolicy(attemptClock, TimeSpan.FromHours(1), 1, TimeSpan.Zero, TimeSpan.Zero, peer: "c-independent-clocks");
        var budget = DeadlineBudget.Start(initial.UtcDateTime + TimeSpan.FromHours(2), budgetClock);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var call = policy.ExecuteAsync(static (signal, ct) => BlockUntilCanceledAsync(signal, ct), entered, CancellationToken.None, budget).AsTask();
        await entered.Task.WaitAsync(Bound, TimeProvider.System, CancellationToken.None);
        var pending = !call.IsCompleted;

        if (expireBudget)
            budgetClock.Advance(TimeSpan.FromHours(2));
        else
            attemptClock.Advance(TimeSpan.FromHours(1));

        var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(new ValueTask<int>(call), Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(pending).IsTrue();
        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.DeadlineExceeded);
        _ = await Assert.That(error.Status.Detail).IsEqualTo(expireBudget ? "Request deadline exceeded." : "All attempts timed out.");
    }

    /// <summary>A payload limit rejection remains terminal even though temporary resource exhaustion is retryable.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PayloadLimitRejectionIsNotRetried(CancellationToken cancellationToken)
    {
        var error = new BinaryCallError { Detail = "Payload size limit is 33554432 bytes." };
        error.Trailers.Add(new BinaryCallError.Types.Trailer { Key = Frames.ErrorCodeTrailer, Text = Frames.PayloadTooLargeCode });
        var rpc = BinaryClientProtocol.ParseReply(
            SetAsyncResponse.Parser,
            Unsafe.BitCast<CacheTransportStatusCode, int>(CacheTransportStatusCode.ResourceExhausted),
            error.ToByteArray());
        var box = new IntBox();
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(1), 3, TimeSpan.Zero, TimeSpan.Zero);
        var call = policy.ExecuteAsync(
            static (state, _) => state.Count.Increment() == 1 ? ValueTask.FromException<int>(state.Failure!) : ValueTask.FromResult(42),
            (Count: box, rpc.Failure),
            cancellationToken);

        var failure = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(call, TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(CacheTransportStatusCode.ResourceExhausted);
        _ = await Assert.That(failure.Message).IsEqualTo(error.Detail);
        _ = await Assert.That(box.Count).IsEqualTo(1);
    }

    /// <summary>Rejects a call queued behind the concurrency gate when drain begins before execution.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task QueuedCallRejectedOnDrainAsync(CancellationToken cancellationToken)
    {
        var timeout = TimeSpan.FromSeconds(5);
        var clock = new FakeTimeProvider(new DateTimeOffset(2000, 1, 1, 0, 0, 0, TimeSpan.Zero));
        await using var policy = new CallPolicy(clock, timeout, 1, TimeSpan.Zero, TimeSpan.Zero, 1, "c-drain-queue");
        var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new EnterReleaseGate(firstEntered, releaseFirst);

        var first = policy.ExecuteAsync(
            static async (g, ct) =>
            {
                g.Entered.SetResult();
                await g.Release.Task.WaitAsync(Timeout.InfiniteTimeSpan, TimeProvider.System, ct);
                return 1;
            },
            gate,
            CancellationToken.None);

        await firstEntered.Task.WaitAsync(timeout, TimeProvider.System, CancellationToken.None);

        var queued = policy.ExecuteAsync(static (_, _) => ValueTask.FromResult(2), 0, CancellationToken.None);
        var queuedPending = !queued.IsCompleted;

        policy.BeginDrain();
        releaseFirst.SetResult();

        _ = await Assert.That(queuedPending).IsTrue();
        _ = await Assert.That(await first).IsEqualTo(1);
        var ex = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(queued, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(ex.StatusCode).IsEqualTo(CacheTransportStatusCode.Unavailable);
    }

    /// <summary>Retries a transient failure and returns the second attempt's result.</summary>
    /// <param name="status">The gRPC status, or null to inject an HTTP transport error.</param>
    /// <param name="reason">The expected retry metric label.</param>
    [Test]
    [Arguments(CacheTransportStatusCode.Unavailable, "unavailable")]
    [Arguments(CacheTransportStatusCode.Internal, "internal")]
    [Arguments(CacheTransportStatusCode.ResourceExhausted, "resource_exhausted")]
    [Arguments(CacheTransportStatusCode.Cancelled, "canceled")]
    [Arguments(CacheTransportStatusCode.DeadlineExceeded, "deadline_exceeded")]
    [Arguments(null, "http_request")]
    public async Task RetriesTransientFailureAsync(CacheTransportStatusCode? status, string reason)
    {
        using var sink = new MeasurementSink(MeterRegistry.Meter);
        var peer = $"c-transient-{Guid.NewGuid():N}";
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(1), 2, TimeSpan.Zero, TimeSpan.Zero, peer: peer);
        var box = new IntBox();
        Exception error = status is { } code ? new SquirixTransportException(new CallStatus(code, "transient")) : new HttpRequestException("down");
        var value = await policy.ExecuteAsync(
            static (state, _) => state.Counter.Increment() == 1 ? ValueTask.FromException<int>(state.Error) : new ValueTask<int>(8),
            (Counter: box, Error: error),
            CancellationToken.None);

        _ = await Assert.That(value).IsEqualTo(8);
        _ = await Assert.That(box.Count).IsEqualTo(2);
        _ = await Assert.That(sink.HasEvent("squirix_call_policy_retries_total", ("peer", peer), ("reason", reason))).IsTrue();
    }

    /// <summary>Stops on HttpRequestException when maxAttempts is 1.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StopsHttpWhenMaxAttemptsIsOneAsync(CancellationToken cancellationToken)
    {
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(1), 1, TimeSpan.Zero, TimeSpan.Zero, peer: "c-http-stop");
        _ = await AsyncAssert.ThrowsAsync<HttpRequestException, int>(
            policy.ExecuteAsync(static (_, _) => ValueTask.FromException<int>(new HttpRequestException("boom")), 0, CancellationToken.None),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    private static async ValueTask<int> BlockUntilCanceledAsync(TaskCompletionSource entered, CancellationToken cancellationToken)
    {
        _ = entered.TrySetResult();
        await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, cancellationToken).ConfigureAwait(false);
        return 0;
    }

    private static async Task HammerExecuteUntilDisposedAsync(
        CallPolicy policy,
        ManualResetEventSlim drained,
        ConcurrentQueue<string> faults,
        TaskCompletionSource readySignal,
        Task startGate)
    {
        var warmedUp = false;
        while (!drained.IsSet)
        {
            try
            {
                _ = await policy.ExecuteAsync(static (_, _) => ValueTask.FromResult(1), 0, CancellationToken.None);
            }
            catch (Exception ex) when (ex is SquirixTransportException or OperationCanceledException)
            {
                return; // Drain rejection or shutdown cancellation - legitimate outcome.
            }
            catch (ObjectDisposedException disposed)
            {
                // THE regression signature: use-after-dispose of the concurrency semaphore.
                // Classification keys on ObjectDisposedException.ObjectName instead of stack-trace
                // text: both policies throw their post-enter check via ThrowIf(..., this), which
                // reports the policy type name, so only an ObjectName identifying SemaphoreSlim
                // counts as a fault.
                if (string.Equals(disposed.ObjectName, nameof(SemaphoreSlim), StringComparison.Ordinal))
                    faults.Enqueue(disposed.ToString());

                return;
            }

            if (warmedUp)
                continue;

            // Warm-up done: report ready, then hold until every caller is ready so the hammer starts together.
            warmedUp = true;
            _ = readySignal.TrySetResult();
            await startGate;
        }
    }

    private static Task[] StartHammerCallers(CallPolicy policy, ManualResetEventSlim drained, ConcurrentQueue<string> faults, Task startGate, int count, out Task[] callers)
    {
        var started = new Task[count];
        callers = new Task[count];
        for (var i = 0; i < count; i++)
        {
            var readySignal = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            started[i] = readySignal.Task;
            callers[i] = StartCallerAsync(readySignal);
        }

        return started;

        Task StartCallerAsync(TaskCompletionSource readySignal)
        {
            return Task.Factory.StartNew(
                () => HammerExecuteUntilDisposedAsync(policy, drained, faults, readySignal, startGate),
                CancellationToken.None,
                TaskCreationOptions.LongRunning,
                TaskScheduler.Default).Unwrap();
        }
    }

    [Immutable]
    private sealed class EnterReleaseGate
    {
        internal EnterReleaseGate(TaskCompletionSource entered, TaskCompletionSource release)
        {
            Entered = entered;
            Release = release;
        }

        internal TaskCompletionSource Entered { get; }

        internal TaskCompletionSource Release { get; }
    }

    private sealed class IntBox
    {
        private int _count;

        internal int Count => Volatile.Read(ref _count);

        internal int Increment() => Interlocked.Increment(ref _count);
    }
}
