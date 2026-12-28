using System;
using System.Collections.Concurrent;
using System.IO;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests;

/// <summary>Checks the negotiated peer channel between independently composed native node listeners.</summary>
public sealed class NativePeerTransportTests
{
    private const int ClusterTimeoutMilliseconds = 30_000;
    private const int TestTimeoutMilliseconds = 15_000;
    private static readonly TimeSpan CompletionTimeout = TimeSpan.FromSeconds(5);
    private static readonly TimeSpan DialTimeout = TimeSpan.FromSeconds(5);

    /// <summary>Both roles exchange binary messages under mTLS and preserve explicit peer operation statuses.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Timeout(ClusterTimeoutMilliseconds)]
    public async Task AuthenticatedNodesExchangePeerFrames(CancellationToken cancellationToken)
    {
        using var firstPort = ListenPortPool.IntegrationTests.HoldPort();
        using var secondPort = ListenPortPool.IntegrationTests.HoldPort();
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers([new ClusterNode("nodeA", firstPort.HttpUri), new ClusterNode("nodeB", secondPort.HttpUri)], ref identity);
        using var owner = identity!;
        await using var first = await StartNodeAsync(firstPort, peers, owner, "nodeA", cancellationToken);
        await using var second = await StartNodeAsync(secondPort, peers, owner, "nodeB", cancellationToken);
        try
        {
            using var lease = first.Services.GetRequiredService<IServerClientPool>().LeaseChannel("nodeB", cancellationToken);
            var pong = await lease.Client.SendAsync(PeerOperation.Ping, new SetAsyncResponse(), SetAsyncResponse.Parser, lease.Token);
            _ = await Assert.That(pong.CalculateSize()).IsEqualTo(0);
            var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                lease.Client.SendAsync(Unsafe.BitCast<byte, PeerOperation>(byte.MaxValue), new SetAsyncResponse(), SetAsyncResponse.Parser, lease.Token),
                CompletionTimeout,
                TimeProvider.System,
                cancellationToken);
            _ = await Assert.That(refused.StatusCode).IsEqualTo(FrameStatus.Unimplemented);
            var ack = await second.Services.GetRequiredService<IServerClientPool>().ForNode("nodeA").SendAsync(
                PeerOperation.Ping,
                new SetAsyncResponse(),
                SetAsyncResponse.Parser,
                cancellationToken);
            _ = await Assert.That(ack.CalculateSize()).IsEqualTo(0);
        }
        finally
        {
            await first.StopAsync(CancellationToken.None);
            await second.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>A transfer waiting for its connection and a second queued transfer leave the peer available for control traffic.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Timeout(ClusterTimeoutMilliseconds)]
    public async Task ControlCallsBypassQueuedStateTransfers(CancellationToken cancellationToken)
    {
        using var firstPort = ListenPortPool.IntegrationTests.HoldPort();
        using var secondPort = ListenPortPool.IntegrationTests.HoldPort();
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers([new ClusterNode("nodeA", firstPort.HttpUri), new ClusterNode("nodeB", secondPort.HttpUri)], ref identity);
        using var owner = identity!;
        await using var first = await StartNodeAsync(firstPort, peers, owner, "nodeA", cancellationToken);
        await using var second = await StartNodeAsync(secondPort, peers, owner, "nodeB", cancellationToken);
        try
        {
            var address = peers[1].InterNodeUri!;
            var material = first.Services.GetRequiredService<MtlsCertificate>();
            var verifier = new PeerHandshakeVerifier(material.PeerChains!, TimeProvider.System, NullLogger.Instance);
            var tls = NativePeerClient.CreateTlsOptions(address.DnsSafeHost, "nodeB", material, verifier);
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var dialCount = 0;

            async ValueTask<EndPoint> ResolveAsync(CancellationToken token)
            {
                if (Interlocked.Increment(ref dialCount) != 1)
                    return new DnsEndPoint(address.DnsSafeHost, address.Port);
                entered.SetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, token);
                return new DnsEndPoint(address.DnsSafeHost, address.Port);
            }

            var samples = new ConcurrentQueue<PeerExchangeTiming>();
            using var channel = new NativePeerClient((address, "nodeB"), material, verifier, new TrackedConnections(), (DialTimeout, TimeProvider.System), null, new PeerSocketOptions(tls, ResolveAsync))
            {
                ObserveExchange = samples.Enqueue,
            };
            using var transfer = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var firstTransfer = channel.SendAsync(PeerOperation.TransferReplicaState, new SetAsyncResponse(), SetAsyncResponse.Parser, transfer.Token);
            await entered.Task.WaitAsync(cancellationToken);
            var queuedTransfer = channel.SendAsync(PeerOperation.TransferReplicaState, new SetAsyncResponse(), SetAsyncResponse.Parser, transfer.Token);
            try
            {
                var ping = await channel.SendAsync(PeerOperation.Ping, new SetAsyncResponse(), SetAsyncResponse.Parser, cancellationToken);
                _ = await Assert.That(ping.CalculateSize()).IsEqualTo(0);
                _ = await Assert.That(Volatile.Read(ref dialCount)).IsEqualTo(2);
                _ = await Assert.That(queuedTransfer.IsCompleted).IsFalse();
            }
            finally
            {
                await transfer.CancelAsync();
                _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(
                    Task.WhenAll(firstTransfer, queuedTransfer),
                    CompletionTimeout,
                    TimeProvider.System,
                    cancellationToken);
                _ = await Assert.That(firstTransfer.IsCanceled).IsTrue();
                _ = await Assert.That(queuedTransfer.IsCanceled).IsTrue();
                await VerifySamplesAsync([.. samples]);
            }
        }
        finally
        {
            await first.StopAsync(CancellationToken.None);
            await second.StopAsync(CancellationToken.None);
        }
    }

    /// <summary>The listener echoes each request ID and refuses its reuse on the same TLS session.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(TestTimeoutMilliseconds)]
    public async Task PipelinedFramesKeepTheirOwnStatus(CancellationToken token)
    {
        using var firstPort = ListenPortPool.IntegrationTests.HoldPort();
        using var secondPort = ListenPortPool.IntegrationTests.HoldPort();
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers([new ClusterNode("nodeA", firstPort.HttpUri), new ClusterNode("nodeB", secondPort.HttpUri)], ref identity);
        using var owner = identity!;
        await using var first = await StartNodeAsync(firstPort, peers, owner, "nodeA", token);
        await using var second = await StartNodeAsync(secondPort, peers, owner, "nodeB", token);
        try
        {
            var address = peers[1].InterNodeUri!;
            var material = first.Services.GetRequiredService<MtlsCertificate>();
            var verifier = new PeerHandshakeVerifier(material.PeerChains!, TimeProvider.System, NullLogger.Instance);
            var tls = NativePeerClient.CreateTlsOptions(address.DnsSafeHost, "nodeB", material, verifier);
            using var socket = new TcpClient();
            await socket.ConnectAsync(address.DnsSafeHost, address.Port, token);
            await using var stream = new SslStream(socket.GetStream());
            await stream.AuthenticateAsClientAsync(tls, token);
            var frames = GC.AllocateUninitializedArray<byte>(2 * PeerFrames.RequestBytes);
            var ping = new PeerFrames.Request(0, -1, PeerOperation.Ping, 0, 0, 0, Id: 17);
            var unknown = ping with { Operation = Unsafe.BitCast<byte, PeerOperation>(byte.MaxValue), Id = 19 };
            PeerFrames.WriteRequest(frames, in ping);
            PeerFrames.WriteRequest(frames.AsSpan(PeerFrames.RequestBytes), in unknown);
            await stream.WriteAsync(frames, token);
            var replies = new (long Id, FrameStatus Status)[2];
            var header = GC.AllocateUninitializedArray<byte>(PeerFrames.ReplyBytes);
            for (var i = 0; i < replies.Length; i++)
            {
                await stream.ReadExactlyAsync(header, token);
                var (status, size) = PeerFrames.ReadReply(header);
                _ = await Assert.That(size).IsEqualTo(0);
                replies[i] = (PeerFrames.ReadReplyId(header), Unsafe.BitCast<int, FrameStatus>(status));
            }

            _ = await Assert.That(replies).Contains((17L, FrameStatus.Ok));
            _ = await Assert.That(replies).Contains((19L, FrameStatus.Unimplemented));
            await stream.WriteAsync(frames.AsMemory(PeerFrames.RequestBytes), token);
            await ExpectClosedAsync(stream, token);
        }
        finally
        {
            await first.StopAsync(CancellationToken.None);
            await second.StopAsync(CancellationToken.None);
        }
    }

    private static async Task ExpectClosedAsync(SslStream stream, CancellationToken token)
    {
        try
        {
            _ = await Assert.That(await stream.ReadAsync(new byte[1], token)).IsEqualTo(0);
        }
        catch (IOException)
        {
            // The peer can reset the TCP socket instead of sending close_notify.
        }
    }

    private static async Task<ServerApplication> StartNodeAsync(HeldPort port, ServerPeer[] peers, ClusterIdentity identity, string name, CancellationToken cancellationToken)
    {
        var options = new TopologyOptions(peers) { NodeId = name, Uri = port.HttpUri };
        var material = await identity.ResolveNodeStartupForBindAsync(options, TestNodeProfile.Normal, null, cancellationToken);
        var services = TestNodeBuilder.CreateServices();
        await TransportFixture.ConfigureBuilderAsync(services, options, Configure, cancellationToken);

        var host = services.BuildNode();
        port.Dispose();
        await SquirixServer.ApplicationHandle.StartWithRollbackAsync(host, static (_, _) => Task.CompletedTask, cancellationToken);
        return host;

        void Configure(CompositionArgs args)
        {
            args.MtlsOptions = material.Options;
            args.Certificate = material.Certificate;
            args.ManagementUri = new Uri("https://127.0.0.1:0");
        }
    }

    private static async Task VerifySamplesAsync(PeerExchangeTiming[] completed)
    {
        _ = await Assert.That(completed.Length).IsEqualTo(2);
        _ = await Assert.That(completed[0].Replied).IsTrue();
        _ = await Assert.That(completed[0].Tls).IsGreaterThan(0L);
        _ = await Assert.That(completed[1].CallerCancelled).IsTrue();
        _ = await Assert.That(completed[1].Dial).IsGreaterThan(0L);
        _ = await Assert.That(completed[1].Tls).IsEqualTo(0L);
    }
}
