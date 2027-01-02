using System;
using System.Diagnostics;
using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Diagnostics;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Networking;

/// <summary>The partition proxy forwards, holds, resets, and heals loopback connections on explicit signals only.</summary>
public sealed class TcpPartitionProxyTests
{
    private static readonly byte[] Payload = [1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15, 16];
    private static readonly TimeSpan WaiterGuard = TimeSpan.FromSeconds(10);

    /// <summary>Waiters share updates while cancellation affects only its own waiter and later waits still observe new data.</summary>
    [Test]
    public async Task CanceledWaiterDoesNotLoseUpdates(CancellationToken cancellationToken)
    {
        await using var echo = EchoUpstream.Start();
        await using var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, cancellationToken);
        using var client = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);
        await proxy.WaitForConnectionAsync(1, cancellationToken);
        using var canceled = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var canceledWait = proxy.WaitForForwardedAsync(ProxyDirection.ClientToUpstream, Payload.Length, canceled.Token);
        var first = proxy.WaitForForwardedAsync(ProxyDirection.ClientToUpstream, Payload.Length, cancellationToken);
        var second = proxy.WaitForForwardedAsync(ProxyDirection.ClientToUpstream, Payload.Length, cancellationToken);
        _ = await Assert.That(first.IsCompleted || second.IsCompleted).IsFalse();

        await canceled.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(canceledWait, WaiterGuard, TimeProvider.System, cancellationToken);
        _ = await client.SendAsync(Payload, SocketFlags.None, cancellationToken);
        var echoed = await ProxyTestSockets.ReceiveExactlyAsync(client, Payload.Length, cancellationToken);
        await Task.WhenAll(first, second);
        await SequenceAssert.EqualAsync(Payload, echoed);

        var next = proxy.WaitForForwardedAsync(ProxyDirection.ClientToUpstream, Payload.Length * 2L, cancellationToken);
        _ = await Assert.That(next.IsCompleted).IsFalse();
        _ = await client.SendAsync(Payload, SocketFlags.None, cancellationToken);
        echoed = await ProxyTestSockets.ReceiveExactlyAsync(client, Payload.Length, cancellationToken);
        await next;
        await SequenceAssert.EqualAsync(Payload, echoed);
    }

    /// <summary>A client that resets before it is bridged does not stop the proxy from bridging the next connection.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task ClientResetBeforeBridgingKeepsAccepting(CancellationToken cancellationToken)
    {
        await using var echo = EchoUpstream.Start();
        await using var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, cancellationToken);
        using (var doomed = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken))
            doomed.LingerState = new LingerOption(true, 0);

        using var next = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);
        _ = await next.SendAsync(Payload, SocketFlags.None, cancellationToken);
        var echoed = await ProxyTestSockets.ReceiveExactlyAsync(next, Payload.Length, cancellationToken);

        await SequenceAssert.EqualAsync(Payload, echoed);
        _ = await Assert.That(proxy.RefusedConnections).IsEqualTo(0);
    }

    /// <summary>Disposal with bridged connections completes and leaves the clients closed.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task DisposeWithLiveConnectionsCompletes(CancellationToken cancellationToken)
    {
        await using var echo = EchoUpstream.Start();
        var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, cancellationToken);
        using var first = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);
        using var second = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);
        _ = await first.SendAsync(Payload, SocketFlags.None, cancellationToken);
        _ = await ProxyTestSockets.ReceiveExactlyAsync(first, Payload.Length, cancellationToken);
        await proxy.WaitForConnectionAsync(2, cancellationToken);

        await proxy.DisposeAsync();
        await proxy.DisposeAsync();

        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(0);
        _ = await Assert.That(await ProxyTestSockets.IsClosedAsync(first, cancellationToken)).IsTrue();
        _ = await Assert.That(await ProxyTestSockets.IsClosedAsync(second, cancellationToken)).IsTrue();
    }

    /// <summary>Bytes cross the proxy in both directions and every direction counts what it forwarded.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task ForwardsBothDirectionsAndCounts(CancellationToken cancellationToken)
    {
        await using var echo = EchoUpstream.Start();
        await using var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, cancellationToken);
        using var client = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);

        _ = await client.SendAsync(Payload, SocketFlags.None, cancellationToken);
        var echoed = await ProxyTestSockets.ReceiveExactlyAsync(client, Payload.Length, cancellationToken);
        await proxy.WaitForForwardedAsync(ProxyDirection.ClientToUpstream, Payload.Length, cancellationToken);
        await proxy.WaitForForwardedAsync(ProxyDirection.UpstreamToClient, Payload.Length, cancellationToken);

        await SequenceAssert.EqualAsync(Payload, echoed);
        _ = await Assert.That(proxy.BytesForwarded(ProxyDirection.ClientToUpstream)).IsEqualTo(Payload.Length);
        _ = await Assert.That(proxy.BytesForwarded(ProxyDirection.UpstreamToClient)).IsEqualTo(Payload.Length);
        _ = await Assert.That(proxy.AcceptedConnections).IsEqualTo(1);
        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(1);
        _ = await Assert.That(proxy.RefusedConnections).IsEqualTo(0);
    }

    /// <summary>A FIN in one direction keeps the other direction forwarding, and the connection closes once both ended.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task HalfCloseKeepsOtherDirectionOpen(CancellationToken cancellationToken)
    {
        using var listener = ProxyTestSockets.Listen();
        await using var proxy = TcpPartitionProxy.StartListening(ProxyTestSockets.LocalEndPointOf(listener), cancellationToken);
        using var client = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);
        await proxy.WaitForConnectionAsync(1, cancellationToken);
        using var upstream = await listener.AcceptAsync(cancellationToken);

        client.Shutdown(SocketShutdown.Send);

        _ = await Assert.That(await ProxyTestSockets.IsClosedAsync(upstream, cancellationToken)).IsTrue();
        _ = await upstream.SendAsync(Payload, SocketFlags.None, cancellationToken);
        var received = await ProxyTestSockets.ReceiveExactlyAsync(client, Payload.Length, cancellationToken);

        await SequenceAssert.EqualAsync(Payload, received);
        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(1);

        upstream.Shutdown(SocketShutdown.Send);
        _ = await Assert.That(await ProxyTestSockets.IsClosedAsync(client, cancellationToken)).IsTrue();
        await proxy.WaitForActiveConnectionsAsync(0, cancellationToken);

        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(0);
        _ = await Assert.That(proxy.RefusedConnections).IsEqualTo(0);
    }

    /// <summary>Healing releases a gate a pump is parked on without aborting the connection.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task HealReleasesParkedPump(CancellationToken cancellationToken)
    {
        await using var echo = EchoUpstream.Start();
        await using var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, cancellationToken);
        using var client = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);

        proxy.Hold(ProxyDirection.ClientToUpstream);
        _ = await client.SendAsync(Payload, SocketFlags.None, cancellationToken);
        await proxy.WaitUntilHeldAsync(ProxyDirection.ClientToUpstream, cancellationToken);

        proxy.Heal();
        var echoed = await ProxyTestSockets.ReceiveExactlyAsync(client, Payload.Length, cancellationToken);

        _ = await Assert.That(proxy.IsHeld(ProxyDirection.ClientToUpstream)).IsFalse();
        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(1);
        await SequenceAssert.EqualAsync(Payload, echoed);
    }

    /// <summary>A held direction parks its bytes before the upstream sees them and delivers them intact on release.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task HoldParksBytesUntilRelease(CancellationToken cancellationToken)
    {
        await using var echo = EchoUpstream.Start();
        await using var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, cancellationToken);
        using var client = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);

        proxy.Hold(ProxyDirection.ClientToUpstream);
        _ = await client.SendAsync(Payload, SocketFlags.None, cancellationToken);
        await proxy.WaitUntilHeldAsync(ProxyDirection.ClientToUpstream, cancellationToken);

        _ = await Assert.That(proxy.IsHeld(ProxyDirection.ClientToUpstream)).IsTrue();
        _ = await Assert.That(echo.Received).IsEqualTo(0);
        _ = await Assert.That(proxy.BytesForwarded(ProxyDirection.ClientToUpstream)).IsEqualTo(0);

        proxy.Release(ProxyDirection.ClientToUpstream);
        var echoed = await ProxyTestSockets.ReceiveExactlyAsync(client, Payload.Length, cancellationToken);
        await proxy.WaitForForwardedAsync(ProxyDirection.ClientToUpstream, Payload.Length, cancellationToken);

        _ = await Assert.That(proxy.IsHeld(ProxyDirection.ClientToUpstream)).IsFalse();
        await SequenceAssert.EqualAsync(Payload, echoed);
        _ = await Assert.That(echo.Received).IsEqualTo(Payload.Length);
        _ = await Assert.That(proxy.BytesForwarded(ProxyDirection.ClientToUpstream)).IsEqualTo(Payload.Length);
    }

    /// <summary>A held upstream-to-client direction lets the request reach the upstream but parks the reply until release.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task HoldUpstreamToClientParksReplies(CancellationToken cancellationToken)
    {
        await using var echo = EchoUpstream.Start();
        await using var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, cancellationToken);
        using var client = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);

        proxy.Hold(ProxyDirection.UpstreamToClient);
        _ = await client.SendAsync(Payload, SocketFlags.None, cancellationToken);
        await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, cancellationToken);
        await proxy.WaitForForwardedAsync(ProxyDirection.ClientToUpstream, Payload.Length, cancellationToken);

        _ = await Assert.That(echo.Received).IsEqualTo(Payload.Length);
        _ = await Assert.That(proxy.IsHeld(ProxyDirection.ClientToUpstream)).IsFalse();
        _ = await Assert.That(proxy.BytesForwarded(ProxyDirection.UpstreamToClient)).IsEqualTo(0);

        proxy.Release(ProxyDirection.UpstreamToClient);
        var echoed = await ProxyTestSockets.ReceiveExactlyAsync(client, Payload.Length, cancellationToken);

        await SequenceAssert.EqualAsync(Payload, echoed);
    }

    /// <summary>A pump parked on a held gate is released by a partition, so the partition completes without a release.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task PartitionAbortsParkedPumps(CancellationToken cancellationToken)
    {
        await using var echo = EchoUpstream.Start();
        await using var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, cancellationToken);
        using var client = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);

        proxy.Hold(ProxyDirection.ClientToUpstream);
        _ = await client.SendAsync(Payload, SocketFlags.None, cancellationToken);
        await proxy.WaitUntilHeldAsync(ProxyDirection.ClientToUpstream, cancellationToken);

        await proxy.PartitionAsync();

        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(0);
        _ = await Assert.That(echo.Received).IsEqualTo(0);
        _ = await Assert.That(await ProxyTestSockets.IsClosedAsync(client, cancellationToken)).IsTrue();
    }

    /// <summary>A partition resets the live connections and every new one until the proxy heals.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task PartitionResetsConnectionsUntilHealed(CancellationToken cancellationToken)
    {
        await using var echo = EchoUpstream.Start();
        await using var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, cancellationToken);
        using var live = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);
        _ = await live.SendAsync(Payload, SocketFlags.None, cancellationToken);
        _ = await ProxyTestSockets.ReceiveExactlyAsync(live, Payload.Length, cancellationToken);

        await proxy.PartitionAsync();

        _ = await Assert.That(proxy.IsPartitioned).IsTrue();
        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(0);
        _ = await Assert.That(await ProxyTestSockets.IsClosedAsync(live, cancellationToken)).IsTrue();

        _ = await Assert.That(await ProxyTestSockets.ConnectIsRefusedAsync(proxy.ListenEndPoint, cancellationToken)).IsTrue();
        _ = await Assert.That(proxy.RefusedConnections).IsEqualTo(1);
        _ = await Assert.That(proxy.AcceptedConnections).IsEqualTo(1);

        proxy.Heal();
        using var healed = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, cancellationToken);
        _ = await healed.SendAsync(Payload, SocketFlags.None, cancellationToken);
        var echoed = await ProxyTestSockets.ReceiveExactlyAsync(healed, Payload.Length, cancellationToken);

        _ = await Assert.That(proxy.IsPartitioned).IsFalse();
        await SequenceAssert.EqualAsync(Payload, echoed);
        _ = await Assert.That(proxy.AcceptedConnections).IsEqualTo(2);
        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(1);
    }

    /// <summary>A peer lost during accept does not prevent the next client from getting its echo.</summary>
    /// <param name="error">The socket error reported for the lost peer.</param>
    /// <param name="token">Cancels the client operations.</param>
    [Test]
    [Arguments(SocketError.ConnectionReset)]
    [Arguments(SocketError.ConnectionAborted)]
    [Timeout(10_000)]
    public async Task EchoAcceptsNextClientAfterPeerLoss(SocketError error, CancellationToken token)
    {
        var attempts = 0;
        await using var echo = EchoUpstream.Start(listener => ++attempts == 1
            ? ValueTask.FromException<Socket>(new SocketException(Convert.ToInt32(error, CultureInfo.InvariantCulture)))
            : listener.AcceptAsync(CancellationToken.None));

        using var client = await ProxyTestSockets.ConnectAsync(echo.EndPoint, token);
        _ = await client.SendAsync(Payload, SocketFlags.None, token);
        var received = await ProxyTestSockets.ReceiveExactlyAsync(client, Payload.Length, token);
        await SequenceAssert.EqualAsync(Payload, received);
    }

    /// <summary>Only matched live and new connections are reset, while a kept socket can still exchange bytes.</summary>
    [Test]
    [Timeout(30_000)]
    public async Task SelectivePartitionKeepsOtherClient(CancellationToken token)
    {
        var trace = FailureTrace<Stage>.For(TestContext.GetRequiredCurrent(), static item => item.ToString());
        var started = Stopwatch.GetTimestamp();
        await using var echo = EchoUpstream.Start();
        await using var proxy = TcpPartitionProxy.StartListening(echo.EndPoint, token);
        Record("connect-kept");
        using var kept = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, token);
        Record("connect-blocked");
        using var blocked = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, token);
        Record("await-upstream");
        await proxy.WaitForInitialConnectionsAsync(2, token);
        var keptPort = ProxyTestSockets.LocalEndPointOf(kept).Port;

        Record("partition");
        await proxy.PartitionClientsAsync(port => port != keptPort);
        Record("blocked-close");
        _ = await Assert.That(await ProxyTestSockets.IsClosedAsync(blocked, token)).IsTrue();
        Record("refuse-new");
        _ = await Assert.That(await ProxyTestSockets.ConnectIsRefusedAsync(proxy.ListenEndPoint, token)).IsTrue();
        _ = await Assert.That(proxy.UpstreamConnectFailures).IsEqualTo(0);
        _ = await Assert.That(proxy.RefusedConnections).IsEqualTo(1);
        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(1);
        Record("kept-echo");
        _ = await kept.SendAsync(Payload, SocketFlags.None, token);
        var received = await ProxyTestSockets.ReceiveExactlyAsync(kept, Payload.Length, token);
        await SequenceAssert.EqualAsync(Payload, received);

        proxy.Heal();
        Record("connect-healed");
        using var healed = await ProxyTestSockets.ConnectAsync(proxy.ListenEndPoint, token);
        Record("healed-echo");
        _ = await healed.SendAsync(Payload, SocketFlags.None, token);
        var recovered = await ProxyTestSockets.ReceiveExactlyAsync(healed, Payload.Length, token);
        await SequenceAssert.EqualAsync(Payload, recovered);
        Record("dispose");
        return;

        void Record(string name)
        {
            trace.Record(new Stage(name, Stopwatch.GetElapsedTime(started), proxy.ActiveConnections, proxy.AcceptedConnections, proxy.RefusedConnections, proxy.UpstreamConnectFailures)
            {
                Endpoints = (proxy.ListenEndPoint, proxy.Upstream),
            });
        }
    }

    /// <summary>An unreachable upstream resets the client and counts as a connect failure, not as a partition refusal.</summary>
    /// <param name="cancellationToken">The test cancellation token; bounds the waits only.</param>
    [Test]
    public async Task UpstreamConnectFailureResetsClient(CancellationToken cancellationToken)
    {
        await using var proxy = TcpPartitionProxy.StartListening(ProxyTestSockets.ReserveClosedEndPoint(), cancellationToken);
        var waiting = proxy.WaitForInitialConnectionsAsync(2, cancellationToken);
        _ = await Assert.That(await ProxyTestSockets.ConnectIsRefusedAsync(proxy.ListenEndPoint, cancellationToken)).IsTrue();

        var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(waiting, WaiterGuard, TimeProvider.System, cancellationToken);
        _ = await Assert.That(error.InnerException).IsTypeOf<SocketException>();
        var late = proxy.WaitForInitialConnectionsAsync(2, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(late, WaiterGuard, TimeProvider.System, cancellationToken);
        _ = await Assert.That(proxy.UpstreamConnectFailures).IsEqualTo(1);
        _ = await Assert.That(proxy.RefusedConnections).IsEqualTo(0);
        _ = await Assert.That(proxy.AcceptedConnections).IsEqualTo(0);
        _ = await Assert.That(proxy.ActiveConnections).IsEqualTo(0);
    }

    private readonly record struct Stage(string Name, TimeSpan Elapsed, int Active, long Accepted, long Refused, long Failures)
    {
        internal (IPEndPoint Proxy, IPEndPoint Upstream) Endpoints { get; init; }
    }
}
