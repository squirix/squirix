using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Networking.Peer;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

public sealed class RespPeerTransportTests : ServerUnitTestBase
{
    private static readonly Guid Cluster = Guid.NewGuid();

    [Test]
    public async Task OnlyAdmittedIngressCanDelegate()
    {
        var members = new CatalogMembership(Cluster, 1, [Member("a"), Member("b"), Member("c")], rangeFormat: true);
        var view = new CatalogCheckpoint(Cluster, 1, null, members)
        {
            Ranges = new RangeCatalogState(1, [new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1)],
                new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])),
        };
        var frame = Frame(Cluster);
        RespPeerTransport.RequireAdmission(view, "a", "b", frame);
        await DeniedAsync(view, "a", "absent", frame);
        await DeniedAsync(view, "a", "a", frame);
        await DeniedAsync(view, "absent", "a", frame);
        await DeniedAsync(view, "a", "b", Frame(Guid.NewGuid()));
        await DeniedAsync(view with { Ranges = null }, "a", "b", frame);

        static CatalogAdmission Member(string id) => new(
            new CatalogNodeIdentity(id, Guid.NewGuid(), new Uri($"https://{id}.example:5100"),
                new Uri($"https://{id}.example:6000"), new Uri($"rediss://{id}.example:7200")), Guid.Empty, 1);

        static async Task DeniedAsync(CatalogCheckpoint view, string self, string peer, RespForwardFrame request)
        {
            var failure = await Assert.That(() => RespPeerTransport.RequireAdmission(view, self, peer, request)).Throws<ServerCallException>();
            _ = await Assert.That(failure!.StatusCode).IsEqualTo(FrameStatus.PermissionDenied);
        }
    }

    [Test]
    public async Task ExpiredOrCancelledCommandCannotEnterDispatcher(CancellationToken token)
    {
        using var cancelled = new CancellationTokenSource();
        await cancelled.CancelAsync();
        var count = 0;
        var expired = Frame(Cluster, DateTime.UnixEpoch.Ticks);
        var failure = await Assert.That(async () => await RespPeerTransport.ReceiveAsync(expired, TimeProvider.System, Execute, token))
            .Throws<ServerCallException>();
        _ = await Assert.That(failure!.StatusCode).IsEqualTo(FrameStatus.DeadlineExceeded);
        _ = await Assert.That(async () => await RespPeerTransport.ReceiveAsync(Frame(Cluster), TimeProvider.System, Execute, cancelled.Token))
            .Throws<OperationCanceledException>();
        _ = await Assert.That(count).IsEqualTo(0);

        Task<RespForwardReply> Execute(RespForwardFrame frame, CancellationToken cancellation)
        {
            count++;
            return Task.FromResult(new RespForwardReply { Payload = "+OK\r\n"u8.ToArray() });
        }
    }

    [Test]
    [Timeout(10_000)]
    public async Task PeerCarriesRemainingBudgetAndOriginalIdentity(CancellationToken token)
    {
        var route = PeerProtocol.Route(PeerOperation.RespForward);
        _ = await Assert.That(route.Path).IsEqualTo(PeerProtocol.Prefix + "owner/RespForward");
        _ = await Assert.That(route.OwnerOperation).IsNull();
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        var request = Frame(Cluster);
        var call = RespPeerTransport.SendAsync(pool, TimeProvider.System, NativePeerFixture.Node, request, token);
        await using var stream = await remote.AcceptTlsAsync(token);
        var header = new byte[PeerFrames.RequestBytes];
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
        var reply = new RespForwardReply { Payload = ":1\r\n"u8.ToArray() };
        await NativePeerFixture.ReplyAsync(stream, reply.ToByteArray(), token);
        var result = await call.WaitAsync(token);
        _ = await Assert.That(result.Payload.AsSpan().SequenceEqual(reply.Payload)).IsTrue();
    }

    [Test]
    [Timeout(10_000)]
    public async Task LostMutationReplyIsUnknownWithoutAnotherAttempt(CancellationToken token)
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
        var failure = await Assert.That(async () => await call.WaitAsync(token)).Throws<ServerCallException>();
        _ = await Assert.That(failure!.Message).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
    }

    [Test]
    [Timeout(10_000)]
    public async Task DisconnectWhileAuthorizingCancelsBeforeAdmission(CancellationToken token)
    {
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        using var caller = CancellationTokenSource.CreateLinkedTokenSource(token);
        var frame = Frame(Cluster);
        var call = RespPeerTransport.SendAsync(pool, TimeProvider.System, NativePeerFixture.Node, frame, caller.Token);
        await using var stream = await remote.AcceptTlsAsync(token);
        _ = await NativePeerFixture.ReadAsync(stream, token);

        var authorizing = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var admitted = false;
        var received = RespPeerRequest.ExecuteAsync(stream, "node-a", frame, AuthorizeAsync, token);
        try
        {
            await authorizing.Task.WaitAsync(token);
            await caller.CancelAsync();
            var failure = await Assert.That(async () => await call.WaitAsync(token)).Throws<ServerCallException>();
            _ = await Assert.That(failure!.Message).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
            _ = await Assert.That(await received.WaitAsync(TimeSpan.FromSeconds(4), token)).IsNull();
            _ = await Assert.That(admitted).IsFalse();
        }
        finally
        {
            release.TrySetResult();
        }

        async Task<RespForwardReply> AuthorizeAsync(string peer, RespForwardFrame input, CancellationToken cancellation)
        {
            authorizing.SetResult();
            await release.Task.WaitAsync(cancellation);
            admitted = true;
            return new RespForwardReply { Payload = ":1\r\n"u8.ToArray() };
        }
    }

    [Test]
    [Timeout(10_000)]
    public async Task ForwardWatcherStopsBeforeSameTlsStreamIsReused(CancellationToken token)
    {
        using var remote = new NativePeerFixture();
        await using var pool = remote.CreatePool();
        var frame = Frame(Cluster);
        var first = RespPeerTransport.SendAsync(pool, TimeProvider.System, NativePeerFixture.Node, frame, token);
        await using var stream = await remote.AcceptTlsAsync(token);
        await ExchangeAsync(first, frame);
        var next = Frame(Cluster);
        await ExchangeAsync(RespPeerTransport.SendAsync(pool, TimeProvider.System, NativePeerFixture.Node, next, token), next);

        async Task ExchangeAsync(Task<RespForwardReply> pending, RespForwardFrame command)
        {
            var request = await NativePeerFixture.ReadAsync(stream, token);
            _ = await Assert.That(request.Operation).IsEqualTo(PeerOperation.RespForward);
            var reply = await RespPeerRequest.ExecuteAsync(stream, "node-a", command,
                static (_, _, _) => Task.FromResult(new RespForwardReply { Payload = ":1\r\n"u8.ToArray() }), token);
            _ = await Assert.That(reply).IsNotNull();
            await NativePeerFixture.ReplyAsync(stream, reply!.ToByteArray(), token);
            var result = await pending.WaitAsync(token);
            _ = await Assert.That(result.Payload.AsSpan().SequenceEqual(reply.Payload)).IsTrue();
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
        Command = "*2\r\n$3\r\nDEL\r\n$1\r\nk\r\n"u8.ToArray(),
    };
}
