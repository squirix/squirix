using System;
using System.Buffers;
using System.Net.Security;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Networking.Peer;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks RESP peer transport.</summary>
public sealed class RespPeerTransportTests : ServerUnitTestBase
{
    private static readonly Guid Cluster = Guid.NewGuid();

    /// <summary>Checks that disconnect while authorizing cancels before admission.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Timeout(10_000)]
    public async Task DisconnectCancelsPendingAdmission(CancellationToken token)
    {
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(token);
        var frame = Frame(Cluster);
        var call = RespPeerTransport.SendAsync(pool, TimeProvider.System, NativePeerFixture.Node, frame, caller.Token);
        await using var stream = await remote.AcceptTlsAsync(token);
        _ = await NativePeerFixture.ReadAsync(stream, token);

        await AssertDisconnectAsync(stream, caller, call, frame, token);
    }

    /// <summary>Checks that expired or cancelled command cannot enter dispatcher.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ExpiredOrCancelledCallsSkipDispatch(CancellationToken token)
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        var count = 0;
        var expired = Frame(Cluster, DateTime.UnixEpoch.Ticks);
        var expiredCall = RespPeerTransport.ReceiveAsync(expired, TimeProvider.System, (_, _) => ExecuteAsync(), token);
        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(expiredCall, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.DeadlineExceeded);
        var cancelledCall = RespPeerTransport.ReceiveAsync(Frame(Cluster), TimeProvider.System, (_, _) => ExecuteAsync(), cancelled.Token);
        _ = await NodeAsyncAssert.ThrowsAsync<OperationCanceledException>(cancelledCall, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(count).IsEqualTo(0);
        return;

        Task<RespForwardReply> ExecuteAsync()
        {
            count++;
            return Task.FromResult(new RespForwardReply { Payload = [.. "+OK\r\n"u8] });
        }
    }

    /// <summary>Checks that lost mutation reply is unknown without another attempt.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Timeout(10_000)]
    public async Task LostMutationReplyIsUnknownWithoutRetry(CancellationToken token)
    {
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        var call = RespPeerTransport.SendAsync(pool, TimeProvider.System, NativePeerFixture.Node, Frame(Cluster), token);
        await using (var stream = await remote.AcceptTlsAsync(token))
            _ = await Assert.That((await NativePeerFixture.ReadAsync(stream, token)).Operation).IsEqualTo(PeerOperation.RespForward);

        using var waiting = CancellationTokenSource.CreateLinkedTokenSource(token);
        var retry = remote.AcceptTcpAsync(waiting.Token);
        _ = await Task.WhenAny(call, retry);
        await waiting.CancelAsync();
        try
        {
            (await retry).Dispose();
        }
        catch (OperationCanceledException) when (waiting.IsCancellationRequested)
        {
            // The one-shot call completed without opening another peer stream.
        }

        _ = await Assert.That(retry.IsCanceled).IsTrue();
        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(call, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(failure.Message).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
    }

    /// <summary>Checks that only admitted ingress can delegate.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task OnlyAdmittedIngressCanDelegate()
    {
        var members = new CatalogMembership(Cluster, 1, [Member("a"), Member("b"), Member("c")], true);
        var view = new CatalogCheckpoint(Cluster, 1, members)
        {
            Ranges = new RangeCatalogState(
                1,
                [new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1)],
                new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])),
        };
        var frame = Frame(Cluster);
        RespPeerTransport.RequireAdmission(view, "a", "b", frame);
        await DeniedAsync(view, "a", "absent", frame);
        await DeniedAsync(view, "a", "a", frame);
        await DeniedAsync(view, "absent", "a", frame);
        await DeniedAsync(view, "a", "b", Frame(Guid.NewGuid()));
        await DeniedAsync(view with { Ranges = null }, "a", "b", frame);
        return;

        static CatalogAdmission Member(string id)
        {
            return new CatalogAdmission(
                new CatalogNodeIdentity(id, Guid.NewGuid(), new Uri($"https://{id}.example:5100"), new Uri($"https://{id}.example:6000"), new Uri($"rediss://{id}.example:7200")),
                Guid.Empty,
                1);
        }

        static async Task DeniedAsync(CatalogCheckpoint view, string self, string peer, RespForwardFrame request)
        {
            var failure = NodeExceptionAssert.For<ServerCallException>().Throws(
                (view, self, peer, request),
                static state => RespPeerTransport.RequireAdmission(state.view, state.self, state.peer, state.request));
            _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.PermissionDenied);
        }
    }

    /// <summary>Checks that peer carries remaining budget and original identity.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Timeout(10_000)]
    public async Task PreservesPeerBudgetAndIdentity(CancellationToken token)
    {
        var (path, ownerOperation) = PeerProtocol.Route(PeerOperation.RespForward);
        _ = await Assert.That(path).IsEqualTo(PeerProtocol.Prefix + "owner/RespForward");
        _ = await Assert.That(ownerOperation).IsNull();
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        var request = Frame(Cluster);
        var call = RespPeerTransport.SendAsync(pool, TimeProvider.System, NativePeerFixture.Node, request, token);
        await using var stream = await remote.AcceptTlsAsync(token);
        var header = GC.AllocateUninitializedArray<byte>(PeerFrames.RequestBytes);
        await stream.ReadExactlyAsync(header, token);
        var frame = PeerFrames.ReadRequest(header);
        _ = await Assert.That(frame.Operation).IsEqualTo(PeerOperation.RespForward);
        _ = await Assert.That(frame.Budget > 0 && frame.Budget <= TimeSpan.FromSeconds(8).Ticks).IsTrue();
        var data = new byte[frame.Metadata + frame.Body];
        await stream.ReadExactlyAsync(data, token);
        var received = RespForwardFrame.Parser.ParseFrom(data.AsSpan(frame.Metadata));
        _ = await Assert.That(received.Hint).IsEqualTo(request.Hint);
        _ = await Assert.That(received.OperationId).IsEqualTo(request.OperationId);
        _ = await Assert.That(received.DeadlineUtcTicks).IsEqualTo(request.DeadlineUtcTicks);
        _ = await Assert.That(received.Command.AsSpan().SequenceEqual(request.Command)).IsTrue();
        var reply = new RespForwardReply { Payload = [.. ":1\r\n"u8] };
        await NativePeerFixture.ReplyAsync(stream, reply.ToByteArray(), token);
        var result = await call.WaitAsync(token);
        _ = await Assert.That(result.Payload.AsSpan().SequenceEqual(reply.Payload)).IsTrue();
    }

    /// <summary>Checks that forward watcher stops before same tls stream is reused.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Timeout(10_000)]
    public async Task StopsWatcherBeforeTlsReuse(CancellationToken token)
    {
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        var frame = Frame(Cluster);
        var first = RespPeerTransport.SendAsync(pool, TimeProvider.System, NativePeerFixture.Node, frame, token);
        await using var stream = await remote.AcceptTlsAsync(token);
        using var probe = MemoryPool<byte>.Shared.Rent(1);
        await ExchangeAsync(first, frame);
        var next = Frame(Cluster);
        await ExchangeAsync(RespPeerTransport.SendAsync(pool, TimeProvider.System, NativePeerFixture.Node, next, token), next);
        return;

        async Task ExchangeAsync(Task<RespForwardReply> pending, RespForwardFrame command)
        {
            var (operation, _, _, id) = await NativePeerFixture.ReadFrameAsync(stream, token);
            _ = await Assert.That(operation).IsEqualTo(PeerOperation.RespForward);
            var reply = await Assert.That(
                                         await RespPeerRequest.ExecuteAsync(
                                             stream,
                                             "node-a",
                                             command,
                                             static (_, _, _) => Task.FromResult(new RespForwardReply { Payload = [.. ":1\r\n"u8] }),
                                             probe.Memory,
                                             token))
                                    .IsNotNull();
            await NativePeerFixture.ReplyAsync(stream, reply.ToByteArray(), token, id);
            var result = await pending.WaitAsync(token);
            _ = await Assert.That(result.Payload.AsSpan().SequenceEqual(reply.Payload)).IsTrue();
        }
    }

    private static async Task AssertDisconnectAsync(SslStream stream, CancellationTokenSource caller, Task<RespForwardReply> call, RespForwardFrame frame, CancellationToken token)
    {
        var authorizing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var admitted = false;
        using var probe = MemoryPool<byte>.Shared.Rent(1);
        var received = RespPeerRequest.ExecuteAsync(stream, "node-a", frame, (_, _, cancellation) => AuthorizeAsync(cancellation), probe.Memory, token);
        try
        {
            await authorizing.Task.WaitAsync(token);
            await caller.CancelAsync();
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(call, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(failure.Message).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
            _ = await Assert.That(await received.WaitAsync(TimeSpan.FromSeconds(4), TimeProvider.System, token)).IsNull();
            _ = await Assert.That(admitted).IsFalse();
        }
        finally
        {
            _ = release.TrySetResult();
            _ = await received;
        }

        return;

        async Task<RespForwardReply> AuthorizeAsync(CancellationToken cancellation)
        {
            authorizing.SetResult();
            await release.Task.WaitAsync(cancellation);
            admitted = true;
            return new RespForwardReply { Payload = [.. ":1\r\n"u8] };
        }
    }

    private static RespForwardFrame Frame(Guid cluster, long? deadline = null) => new()
    {
        Hint = new ClusterDirectHint(Guid.NewGuid().ToString("N"), 1, 2)
        {
            Range = new NativeRangeStamp(cluster, Guid.NewGuid(), 1, Guid.Empty, RangePartitioner.Hash("k")),
        },
        OperationId = Guid.CreateVersion7().ToString("N"),
        ConnectionId = "origin",
        Credential = null,
        DeadlineUtcTicks = deadline ?? DateTime.UtcNow.AddSeconds(8).Ticks,
        Command = [.. "*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n"u8],
    };
}
