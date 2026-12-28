using System;
using System.Diagnostics.Metrics;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Adapters.Wire;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Observability;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Adapters.Wire;

/// <summary>A forward is reported as unreachable only when none of the attempts its call policy made connected to the owner.</summary>
public sealed class ForwardAttemptsTests : DisposableServerUnitTestBase
{
    private const string Owner = "node-b";

    private readonly Meter _testMeter = new("test-forward-attempts");

    /// <summary>Both native roles carry an explicit ping and only forwarding supplies the ring fingerprint.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BothChannelsAnswerExplicitPeerPing(CancellationToken cancellationToken)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool();
        using var lease = pool.LeaseChannel(Owner, cancellationToken);

        var forward = await peer.ExchangePingAsync(pool.ForNode(Owner), cancellationToken);
        var replica = await peer.ExchangePingAsync(lease.Client, lease.Token);

        _ = await Assert.That(forward).IsEqualTo((PeerOperation.Ping, NativePeerFixture.Fingerprint, 0));
        _ = await Assert.That(replica).IsEqualTo((PeerOperation.Ping, string.Empty, 0));
    }

    /// <summary>A forward whose attempt was canceled, as by its per-attempt timeout, reaches the caller as a timeout and never as unreachable.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CanceledAttemptIsATimeout(CancellationToken cancellationToken)
    {
        var forwarder = CreateForwarder(new CapturingCallInvoker(failure: static () => new OperationCanceledException("attempt canceled")));

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            forwarder.GetValueAsync(Owner, new GetValueAsyncRequest { CacheName = "c", Key = "k" }, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.DeadlineExceeded);
        _ = await Assert.That(OwnerUnreachableFailure.IsLocal(failure)).IsFalse();
    }

    /// <summary>The short forward dial bound does not cancel a pending replication dial.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ChannelsUseSeparateDialBounds(CancellationToken cancellationToken)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool(TimeSpan.FromMilliseconds(25), static ct => NeverConnectsAsync(ct));
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        using var lease = pool.LeaseChannel(Owner, caller.Token);
        var replication = NativePeerFixture.PingAsync(lease.Client, lease.Token);
        var forward = NativePeerFixture.PingAsync(pool.ForNode(Owner), cancellationToken);

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(forward, TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        _ = await Assert.That(HasTimeoutCause(failure)).IsTrue();
        _ = await Assert.That(replication.IsCompleted).IsFalse();
        await caller.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(replication, TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
    }

    /// <summary>
    /// Concurrent forwards to an owner whose host drops connection attempts all fail as unreachable well within their per-attempt timeout: they
    /// wait for one pending connection, and once its dial timed out, the next dials fail at once instead of each waiting a full dial bound.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConcurrentForwardsAreUnreachable(CancellationToken cancellationToken)
    {
        const int forwards = 20;
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool(TimeSpan.FromMilliseconds(200), static ct => NeverConnectsAsync(ct));
        var forwarder = CreateForwarder(pool, CreatePolicy(TimeSpan.FromSeconds(3), TimeProvider.System, 1));

        var calls = new Task<GetValueAsyncResponse>[forwards];
        for (var i = 0; i < forwards; i++)
            calls[i] = forwarder.GetValueAsync(Owner, new GetValueAsyncRequest { CacheName = "c", Key = "k" }, cancellationToken);

        for (var i = 0; i < forwards; i++)
        {
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(calls[i], TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
            _ = await Assert.That(OwnerUnreachableFailure.IsLocal(failure)).IsTrue()
                            .Because($"forward {i} must fail as unreachable, not as {failure.StatusCode}: {failure.Message}");
        }
    }

    /// <summary>
    /// A forward that starts with only the leader refusal margin left, towards a host that drops connection attempts, ends as unreachable at the
    /// default connect timeout, before its deadline, and never as a deadline. The deadline and attempt timeout both exceed the dial bound.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConnectFailureLandsBeforeMarginDeadline(CancellationToken cancellationToken)
    {
        var clock = new FakeTimeProvider();
        var dialStarted = new TaskCompletionSource<CancellationToken>(TaskCreationOptions.RunContinuationsAsynchronously);
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreateTimedPool(clock, TopologyOptions.DefaultForwardConnectTimeout, ct => NeverConnectsAsync(ct, dialStarted));
        var forwarder = CreateForwarder(pool, CreatePolicy(ForwardingCallPolicyDefaults.TimeoutPerAttempt, clock));

        var budget = ServerDeadlineBudget.Start(clock.GetUtcNow().UtcDateTime + ElectionTimerOptions.LeaderRefusalMargin, clock);
        var forward = forwarder.GetValueAsync(Owner, new GetValueAsyncRequest { CacheName = "c", Key = "k" }, cancellationToken, false, budget);
        var dial = await dialStarted.Task.WaitAsync(cancellationToken);
        var step = TimeSpan.FromMilliseconds(1);
        clock.Advance(TopologyOptions.DefaultForwardConnectTimeout - step);
        _ = await Assert.That(dial.IsCancellationRequested).IsFalse();
        _ = await Assert.That(forward.IsCompleted).IsFalse();
        clock.Advance(step);
        _ = await Assert.That(dial.IsCancellationRequested).IsTrue();
        _ = await Assert.That(budget.Remaining).IsGreaterThan(TimeSpan.Zero);
        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(forward, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(OwnerUnreachableFailure.IsLocal(failure)).IsTrue();
        _ = await Assert.That(failure.StatusCode).IsNotEqualTo(FrameStatus.DeadlineExceeded);
        _ = await Assert.That(HasTimeoutCause(failure.InnerException)).IsTrue();
    }

    /// <summary>
    /// A forward whose every connect to the owner timed out, as towards a host that drops connection attempts, is reported as unreachable:
    /// the connect timeout of the pool ends each attempt before its per-attempt timeout, and no attempt sent anything.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ConnectTimeoutIsUnreachable(CancellationToken cancellationToken)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool(TimeSpan.FromMilliseconds(50), static ct => NeverConnectsAsync(ct));
        var forwarder = CreateForwarder(pool, CreatePolicy(TimeSpan.FromSeconds(30), TimeProvider.System));

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            forwarder.GetValueAsync(Owner, new GetValueAsyncRequest { CacheName = "c", Key = "k" }, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(OwnerUnreachableFailure.IsLocal(failure)).IsTrue();
        _ = await Assert.That(HasTimeoutCause(failure.InnerException)).IsTrue();
    }

    /// <summary>A peer closing after receipt leaves the result ambiguous before the attempt deadline.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisconnectAfterSentRequestStaysAmbiguous(CancellationToken cancellationToken)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool();
        var forwarder = CreateForwarder(pool, CreatePolicy(TimeSpan.FromSeconds(30), TimeProvider.System, 1));
        var call = forwarder.GetValueAsync(Owner, new GetValueAsyncRequest { CacheName = "c", Key = "k" }, cancellationToken);
        await using var stream = await peer.AcceptTlsAsync(cancellationToken);
        var (operation, _, length) = await NativePeerFixture.ReadAsync(stream, cancellationToken);
        _ = await Assert.That(operation).IsEqualTo(PeerOperation.GetValue);
        _ = await Assert.That(length).IsGreaterThan(0);
        await stream.DisposeAsync();
        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(call, TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        _ = await Assert.That(failure.StatusCode).IsNotEqualTo(FrameStatus.DeadlineExceeded);
        _ = await Assert.That(OwnerUnreachableFailure.IsLocal(failure)).IsFalse();
    }

    /// <summary>
    /// An attempt that may have reached the owner, followed by attempts that failed to connect, leaves the forward ambiguous: the last failure is
    /// a failed connect, yet the forward is not reported as unreachable.
    /// </summary>
    /// <param name="raw">Whether the transport failures surface raw instead of as the client status that carries them.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task EarlierSentAttemptIsNotUnreachable(bool raw, CancellationToken cancellationToken)
    {
        var attempt = 0;
        var invoker = new CapturingCallInvoker(
            failure: () =>
            {
                var cause = ++attempt == 1
                    ? new HttpRequestException(HttpRequestError.ResponseEnded, "the response ended")
                    : new HttpRequestException(HttpRequestError.ConnectionError, "connection refused");
                return raw ? cause : new ServerCallException(FrameStatus.Unavailable, "start failed", cause);
            });
        var forwarder = CreateForwarder(invoker);

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            forwarder.GetValueAsync(Owner, new GetValueAsyncRequest { CacheName = "c", Key = "k" }, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(invoker.Requests.Count).IsEqualTo(3);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(failure.Message).IsNotEqualTo(ServerOpContract.OwnerUnreachableDetail);
        _ = await Assert.That(OwnerUnreachableFailure.IsLocal(failure)).IsFalse();
    }

    /// <summary>Every attempt failing to connect reports the forward as unreachable.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task EveryAttemptRefusedIsUnreachable(CancellationToken cancellationToken)
    {
        var invoker = new CapturingCallInvoker(failure: static () => new HttpRequestException(HttpRequestError.ConnectionError, "connection refused"));
        var forwarder = CreateForwarder(invoker);

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            forwarder.GetValueAsync(Owner, new GetValueAsyncRequest { CacheName = "c", Key = "k" }, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(invoker.Requests.Count).IsEqualTo(3);
        _ = await Assert.That(OwnerUnreachableFailure.IsLocal(failure)).IsTrue();
    }

    /// <summary>
    /// A hop whose TLS handshake failed sent nothing, so it surfaces as the unreachable failure raised on this node although the client gave it
    /// Internal, not Unavailable; an Internal status the owner sent is relayed unchanged.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HandshakeFailureMapsToUnavailable(CancellationToken cancellationToken)
    {
        var handshakeInvoker = new CapturingCallInvoker(
            failure: static () => new ServerCallException(
                FrameStatus.Internal,
                "Cannot start peer call.",
                new HttpRequestException(HttpRequestError.SecureConnectionError, "The SSL connection could not be established.", new ObjectDisposedException("credential"))));
        var handshake = CreateForwarder(handshakeInvoker);
        var owner = CreateForwarder(new CapturingCallInvoker(failure: static () => new ServerCallException(FrameStatus.Internal, "owner failed")));
        var request = new GetValueAsyncRequest { CacheName = "c", Key = "k" };

        var handshakeFailure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            handshake.GetValueAsync(Owner, request, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        var ownerFailure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            owner.GetValueAsync(Owner, request, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(handshakeInvoker.Requests.Count).IsEqualTo(3);
        _ = await Assert.That(OwnerUnreachableFailure.IsLocal(handshakeFailure)).IsTrue();
        _ = await Assert.That((ownerFailure.StatusCode, ownerFailure.Message)).IsEqualTo((FrameStatus.Internal, "owner failed"));
    }

    /// <summary>A forwarded RESP write distinguishes a transport failure from a definite refusal.</summary>
    /// <param name="failureKind">Where the forward failed.</param>
    /// <param name="expectedDetail">The stable outcome detail sent back to the caller.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments("connect", ServerOpContract.OwnerUnreachableDetail)]
    [Arguments("refusal", ServerOpContract.NoWriteMajorityDetail)]
    [Arguments("reply", ServerOpContract.CommitOutcomeUnknownDetail)]
    public async Task ReportsForwardedRespWriteOutcome(string failureKind, string expectedDetail, CancellationToken cancellationToken)
    {
        var invoker = new CapturingCallInvoker(
            failure: () => failureKind switch
            {
                "connect" => new HttpRequestException(HttpRequestError.ConnectionError, "connection refused"),
                "refusal" => ServerOpContract.NoWriteMajority(),
                "reply" => new ServerCallException(FrameStatus.DataLoss, "Malformed peer response."),
                _ => throw new InvalidOperationException("Unknown test failure kind."),
            });
        var forwarder = CreateForwarder(invoker);
        var context = new CacheRequestContext { Path = "/resp/set", ReportUnknownMutationOutcome = true };
        var write = forwarder.SetEntryAsync(Owner, new SetEntryAsyncRequest { CacheName = "resp", Key = "k" }, cancellationToken, context: context);
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(write, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        _ = await Assert.That(error.Error.Detail).IsEqualTo(expectedDetail);
        if (string.Equals(failureKind, "reply", StringComparison.Ordinal))
            _ = await Assert.That(invoker.Requests.Count).IsEqualTo(1);
    }

    /// <summary>
    /// A forward that connected and then hit its per-attempt timeout may have reached the owner, so it ends as a timeout and never as unreachable,
    /// even though the attempt was canceled like a slow connect would be.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task TimeoutAfterConnectIsAmbiguous(CancellationToken cancellationToken)
    {
        using var peer = new NativePeerFixture();
        await using var pool = peer.CreatePool();
        var clock = new FakeTimeProvider();
        var attempt = TimeSpan.FromSeconds(1);
        var forwarder = CreateForwarder(pool, CreatePolicy(attempt, clock, 1));
        var call = forwarder.GetValueAsync(Owner, new GetValueAsyncRequest { CacheName = "c", Key = "k" }, cancellationToken);
        await using var stream = await peer.AcceptTlsAsync(cancellationToken);
        var (operation, _, length) = await NativePeerFixture.ReadAsync(stream, cancellationToken);
        _ = await Assert.That(operation).IsEqualTo(PeerOperation.GetValue);
        _ = await Assert.That(length).IsGreaterThan(0);
        clock.Advance(attempt);
        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(call, TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.DeadlineExceeded);
        _ = await Assert.That(OwnerUnreachableFailure.IsLocal(failure)).IsFalse();
    }

    /// <inheritdoc />
    protected override void DisposeManaged() => _testMeter.Dispose();

    private static IBackpressureClientIdResolver CreateClientIdResolver()
    {
        var expectations = IBackpressureClientIdResolver.Mock(MockBehavior.Strict);
        _ = expectations.Resolve().Returns("jwt:client");
        return expectations.Object;
    }

    /// <summary>Creates a forwarder over a real pool whose owner policy is <paramref name="policy" />.</summary>
    /// <param name="pool">The pool that reaches the owner.</param>
    /// <param name="policy">The call policy of the owner.</param>
    /// <returns>The forwarder.</returns>
    private static OwnerRpcForwarder CreateForwarder(ServerClientPool pool, ServerCallPolicy policy)
    {
        var routed = IServerClientPool.Mock(MockBehavior.Strict);
        _ = routed.ForNode(Arg.Any<string>()).Returns(pool.ForNode(Owner));
        _ = routed.PolicyFor(Arg.Any<string>()).Returns(policy);
        return new OwnerRpcForwarder(routed.Object, CreateGate(), CreateClientIdResolver(), RingAgreements.Create());
    }

    private static IBackpressureGate CreateGate()
    {
        var expectations = IBackpressureGate.Mock(MockBehavior.Strict);
        _ = expectations.AcquireAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
                        .ReturnsAsync(ValueTask.FromResult((Decision.Accepted(), Lease.Empty)));
        return expectations.Object;
    }

    private static bool HasTimeoutCause(Exception? failure)
    {
        for (var current = failure; current != null; current = current.InnerException)
        {
            if (current is SocketException { SocketErrorCode: SocketError.TimedOut })
                return true;
        }

        return false;
    }

    /// <summary>Waits for a connect that never completes, as towards a host that drops connection attempts.</summary>
    /// <param name="cancellationToken">The connect token; the connect timeout cancels it.</param>
    /// <param name="dialStarted">Completed once the dial started, so its timeout is armed; <see langword="null" /> when no test waits for it.</param>
    /// <returns>A task that only ever fails with the cancellation.</returns>
    private static async ValueTask<EndPoint> NeverConnectsAsync(CancellationToken cancellationToken, TaskCompletionSource<CancellationToken>? dialStarted = null)
    {
        _ = dialStarted?.TrySetResult(cancellationToken);
        var never = new TaskCompletionSource<EndPoint>(TaskCreationOptions.RunContinuationsAsynchronously);
        return await never.Task.WaitAsync(cancellationToken);
    }

    /// <summary>Creates a forwarder whose call policy makes up to three attempts without backoff.</summary>
    /// <param name="invoker">The invoker of the owner client.</param>
    /// <returns>The forwarder.</returns>
    private OwnerRpcForwarder CreateForwarder(CapturingCallInvoker invoker)
    {
        var policy = CreatePolicy(TimeSpan.FromSeconds(30), TimeProvider.System);
        var pool = IServerClientPool.Mock(MockBehavior.Strict);
        _ = pool.ForNode(Arg.Any<string>()).Returns(invoker);
        _ = pool.PolicyFor(Arg.Any<string>()).Returns(policy);
        return new OwnerRpcForwarder(pool.Object, CreateGate(), CreateClientIdResolver(), RingAgreements.Create());
    }

    private ServerCallPolicy CreatePolicy(TimeSpan perAttempt, TimeProvider clock, int attempts = 3) => new(
        new ServerCallPolicyInstrumentation(new ServerCallPolicyMetrics(_testMeter), new ServerRpcTimeoutMetrics(_testMeter)),
        clock,
        attempts,
        64,
        Owner,
        new CallPolicyTimeouts(perAttempt, TimeSpan.Zero, TimeSpan.Zero));
}
