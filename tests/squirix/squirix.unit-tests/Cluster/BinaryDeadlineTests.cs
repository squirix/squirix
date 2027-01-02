using System;
using System.Buffers;
using System.Net.Security;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Clustering;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.TestKit;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests.Cluster;

/// <summary>Checks per-attempt timeouts on a shared binary connection.</summary>
public sealed class BinaryDeadlineTests
{
    /// <summary>Expires one call while a later deadline keeps the same socket alive to consume its late reply.</summary>
    /// <param name="read">Whether the shorter attempt is a replayable read or a single-copy mutation.</param>
    /// <param name="cancelCaller">Whether caller cancellation wins before the attempt deadline.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(true, false)]
    [Arguments(true, true)]
    [Arguments(false, false)]
    [Arguments(false, true)]
    public Task ConnectionPreservesIndependentDeadlines(bool read, bool cancelCaller, CancellationToken cancellationToken) => BinaryCompletionPeer.WithPeerAsync(
        (client, peer, token) => read
            ? VerifyIndependentDeadlinesAsync(client, peer, BinaryCompletionPeer.ReadLifetime, cancelCaller, token)
            : VerifyIndependentDeadlinesAsync(client, peer, BinaryCompletionPeer.MutationLifetime, cancelCaller, token),
        cancellationToken);

    /// <summary>Reuses one wire ID while an earlier response still belongs to its original caller.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public Task DelayedConsumerKeepsItsOwnReply(CancellationToken cancellationToken) => BinaryCompletionPeer.WithPeerAsync(VerifyDelayedConsumerAsync, cancellationToken);

    /// <summary>Rejects an oversized single-copy write even if its attempt expires while the sender measures it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public Task ExpiredOversizedWriteKeepsItsSizeError(CancellationToken cancellationToken) =>
        BinaryCompletionPeer.WithPeerAsync(CheckOversizedWriteAsync, cancellationToken, legacy: true);

    /// <summary>A zero-budget watch must observe caller cancellation even when its callback runs after the reply.</summary>
    /// <param name="replay">Whether the peer supports mutation replay.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public Task CancelledWatchWinsOverDeadlineReply(bool replay, CancellationToken cancellationToken) =>
        BinaryCompletionPeer.WithPeerAsync(CheckCancelledWatchAsync, cancellationToken, replay);

    /// <summary>A timer observation from the previous use of a slot cannot cancel a later call.</summary>
    [Test]
    public async Task OldExpiryCannotCancelReusedCall()
    {
        var expires = 10L;
        var prior = BinaryCallLifetime.ReadExpiry(in expires);
        _ = await Assert.That(BinaryCallLifetime.TryComplete(ref expires)).IsTrue();
        BinaryCallLifetime.Start(ref expires, 20);

        _ = await Assert.That(BinaryCallLifetime.TryExpire(ref expires, prior)).IsFalse();
        _ = await Assert.That(BinaryCallLifetime.ReadExpiry(in expires)).IsEqualTo(20L);
        _ = await Assert.That(BinaryCallLifetime.TryExpire(ref expires, 20)).IsTrue();
        _ = await Assert.That(BinaryCallLifetime.TryComplete(ref expires)).IsFalse();
        BinaryCallLifetime.Start(ref expires, 0);
        _ = await Assert.That(BinaryCallLifetime.TryExpire(ref expires, 0)).IsFalse();
        _ = await Assert.That(BinaryCallLifetime.TryComplete(ref expires)).IsTrue();
    }

    /// <summary>The timeout may retire the connection only if it wins admission against the next call.</summary>
    /// <param name="enterFirst">Whether the next call enters before the timeout retires the last call.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TimeoutAndNewAdmissionAreExclusive(bool enterFirst)
    {
        var lifetime = 0;
        _ = await Assert.That(BinaryConnectionLifetime.TryEnter(ref lifetime)).IsTrue();
        BinaryConnectionLifetime.Leave(ref lifetime);
        if (enterFirst)
            _ = await Assert.That(BinaryConnectionLifetime.TryEnter(ref lifetime)).IsTrue();

        _ = await Assert.That(BinaryConnectionLifetime.TryCloseIfIdle(ref lifetime)).IsEqualTo(!enterFirst);
        _ = await Assert.That(BinaryConnectionLifetime.IsOpen(in lifetime)).IsEqualTo(enterFirst);
        if (enterFirst)
        {
            BinaryConnectionLifetime.Leave(ref lifetime);
            _ = await Assert.That(BinaryConnectionLifetime.TryClose(ref lifetime)).IsTrue();
        }

        _ = await Assert.That(BinaryConnectionLifetime.TryEnter(ref lifetime)).IsFalse();
        _ = await Assert.That(BinaryConnectionLifetime.TryClose(ref lifetime)).IsFalse();
    }

    private static async Task CheckCancelledWatchAsync(BinaryCacheClient client, SslStream peer, CancellationToken token)
    {
        using var send = new ManualResetEventSlim();
        using var resume = new ManualResetEventSlim();
        using var caller = new CancellationTokenSource();
        using var bytes = new PausedPayload(send, token);
        var options = new BinaryCallOptions(DateTime.UtcNow.AddMinutes(1), caller.Token, caller.Token);
        var request = new AdministrationRequest { Version = 1, Method = Unsafe.BitCast<ClusterMethod, uint>(ClusterMethod.Watch), Payload = bytes.Payload[..1] };
        var watch = client.CallAsync(BinaryOperation.ClusterEvents, request, AdministrationResponse.Parser, in options).AsTask();
        await bytes.Entered.Task.WaitAsync(token);

        // The last registration runs first. Hold the transport callback while the peer answers.
        await using var registration = caller.Token.Register(() => resume.Wait(token));
        var cancellation = caller.CancelAsync();
        try
        {
            send.Set();
            var header = GC.AllocateUninitializedArray<byte>(Frames.RequestBytes);
            await peer.ReadExactlyAsync(header, token);
            var (id, size, control) = Frames.ReadRequest(header);
            _ = await Assert.That(control & 0xffff).IsEqualTo(0);
            await peer.ReadExactlyAsync(new byte[size], token);
            var reply = GC.AllocateUninitializedArray<byte>(Frames.ReplyBytes);
            Frames.WriteReply(reply, id, 0, Unsafe.BitCast<CacheTransportStatusCode, int>(CacheTransportStatusCode.DeadlineExceeded));
            await peer.WriteAsync(reply, token);
            var error = await AsyncAssert.ThrowsAnyAsync<OperationCanceledException, AdministrationResponse>(
                new ValueTask<AdministrationResponse>(watch), TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(error.CancellationToken).IsEqualTo(caller.Token);
        }
        finally
        {
            resume.Set();
            await cancellation;
        }

        await VerifyCatalogReadAsync(client, peer, token);
    }

    private static async Task VerifyCatalogReadAsync(BinaryCacheClient client, SslStream peer, CancellationToken token)
    {
        var read = new AdministrationRequest { Version = 1, Method = Unsafe.BitCast<ClusterMethod, uint>(ClusterMethod.GetConfirmedSnapshot) };
        var live = new BinaryCallOptions(DateTime.UtcNow.AddSeconds(10), token, token);
        var survivor = client.CallAsync(BinaryOperation.ClusterRead, read, AdministrationResponse.Parser, in live).AsTask();
        var next = await BinaryCompletionPeer.ReadRequestAsync(peer, BinaryOperation.ClusterRead, read, token);
        await BinaryCompletionPeer.ReplyAsync(peer, next, new AdministrationResponse { Version = 1 }, token);
        _ = await Assert.That((await survivor.WaitAsync(token)).Version).IsEqualTo(1U);
    }

    private static async Task CheckOversizedWriteAsync(BinaryCacheClient client, SslStream peer, CancellationToken token)
    {
        using var release = new ManualResetEventSlim();
        using var attempt = new CancellationTokenSource();
        using var bytes = new PausedPayload(release, token);
        var options = new BinaryCallOptions(DateTime.UtcNow.AddMinutes(1), attempt.Token, CancellationToken.None);
        var write = client.SetDistributedAsync(new SetDistributedAsyncRequest { CacheName = "default", Key = "oversized", Value = bytes.Payload }, in options).AsTask();
        try
        {
            await bytes.Entered.Task.WaitAsync(token);
            await attempt.CancelAsync();
            var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, SetAsyncResponse>(
                new ValueTask<SetAsyncResponse>(write),
                TimeSpan.FromSeconds(5),
                TimeProvider.System,
                token);
            _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.ResourceExhausted);
            _ = await Assert.That(error.Status.PayloadTooLarge).IsTrue();
        }
        finally
        {
            release.Set();
        }

        var read = BinaryCompletionPeer.ReadLifetime;
        var survivor = read.Send(client, read.Request, new BinaryCallOptions(DateTime.UtcNow.AddSeconds(10), token, token));
        var id = await BinaryCompletionPeer.ReadRequestAsync(peer, read.Code, read.Request, token);
        await BinaryCompletionPeer.ReplyAsync(peer, id, read.Reply, token);
        _ = await Assert.That((await survivor.WaitAsync(token)).Found).IsTrue();
    }

    private static async Task VerifyDelayedConsumerAsync(BinaryCacheClient client, SslStream peer, CancellationToken token)
    {
        var read = BinaryCompletionPeer.ReadLifetime;
        var options = new BinaryCallOptions(DateTime.UtcNow.AddSeconds(15), CancellationToken.None, CancellationToken.None);
        var first = client.GetDistributedAsync(read.Request, in options);
        var firstId = await BinaryCompletionPeer.ReadRequestAsync(peer, read.Code, read.Request, token);
        var barrier = read.Send(client, read.Request, options);
        var barrierId = await BinaryCompletionPeer.ReadRequestAsync(peer, read.Code, read.Request, token);
        await BinaryCompletionPeer.ReplyAsync(peer, firstId, read.Reply, token);
        await BinaryCompletionPeer.ReplyAsync(peer, barrierId, read.LateReply, token);
        _ = await barrier.WaitAsync(token);

        var next = read.Send(client, read.Request, options);
        var nextId = await BinaryCompletionPeer.ReadRequestAsync(peer, read.Code, read.Request, token);
        _ = await Assert.That(nextId).IsEqualTo(firstId);
        await BinaryCompletionPeer.ReplyAsync(peer, nextId, read.LateReply, token);
        var replacement = await next.WaitAsync(token);
        var original = await first;
        _ = await Assert.That(replacement.Found).IsFalse();
        _ = await Assert.That(original.Found).IsTrue();
        _ = await Assert.That(original.Value.Span.SequenceEqual(read.Reply.Value.Span)).IsTrue();
    }

    private static async Task VerifyIndependentDeadlinesAsync<TRequest, TResponse>(
        BinaryCacheClient client,
        SslStream peer,
        BinaryCompletionPeer.LifetimeOperation<TRequest, TResponse> operation,
        bool cancelCaller,
        CancellationToken token)
        where TRequest : WireMessage
        where TResponse : WireMessage
    {
        var deadline = DateTime.UtcNow.AddSeconds(15);
        var survivorOptions = new BinaryCallOptions(deadline, CancellationToken.None, CancellationToken.None, BinaryCallAlarm.DueAfter(TimeSpan.FromSeconds(15)));
        var survivor = operation.Send(client, operation.Request, survivorOptions);
        var survivorId = await BinaryCompletionPeer.ReadRequestAsync(peer, operation.Code, operation.Request, token);
        using var caller = new CancellationTokenSource();
        var bound = cancelCaller ? TimeSpan.FromSeconds(15) : TimeSpan.FromMilliseconds(250);
        var urgentOptions = new BinaryCallOptions(deadline, caller.Token, caller.Token, BinaryCallAlarm.DueAfter(bound));
        var urgent = operation.Send(client, operation.Request, urgentOptions);
        var urgentId = await BinaryCompletionPeer.ReadRequestAsync(peer, operation.Code, operation.Request, token);
        if (cancelCaller)
            await caller.CancelAsync();
        if (!cancelCaller && operation.UnknownOnDeadline)
        {
            var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, TResponse>(new ValueTask<TResponse>(urgent), TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(error.Status.Detail).IsEqualTo(CommitOutcomeUnknownException.StableDetail);
        }
        else
        {
            var error = await AsyncAssert.ThrowsAnyAsync<OperationCanceledException, TResponse>(
                new ValueTask<TResponse>(urgent),
                TimeSpan.FromSeconds(5),
                TimeProvider.System,
                token);
            _ = await Assert.That(error.CancellationToken.IsCancellationRequested).IsTrue();
            if (cancelCaller)
                _ = await Assert.That(error.CancellationToken).IsEqualTo(caller.Token);
        }

        _ = await Assert.That(survivor.IsCompleted).IsFalse();
        await BinaryCompletionPeer.ReplyAsync(peer, urgentId, operation.LateReply, token);
        await BinaryCompletionPeer.ReplyAsync(peer, survivorId, operation.Reply, token);
        var response = await survivor.WaitAsync(token);
        _ = await Assert.That(response.ToByteArray().AsSpan().SequenceEqual(operation.Reply.ToByteArray())).IsTrue();
    }

    private sealed class PausedPayload : MemoryManager<byte>
    {
        private readonly byte[] _bytes = new byte[Frames.MaxRequestBytes];
        private readonly ManualResetEventSlim _release;
        private readonly CancellationToken _token;

        internal PausedPayload(ManualResetEventSlim release, CancellationToken token)
        {
            _release = release;
            _token = token;
        }

        internal TaskCompletionSource Entered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal ReadOnlyMemory<byte> Payload => CreateMemory(_bytes.Length);

        public override Span<byte> GetSpan()
        {
            _ = Entered.TrySetResult();
            _release.Wait(_token);
            return _bytes;
        }

        public override MemoryHandle Pin(int elementIndex = 0) => throw new NotSupportedException();

        public override void Unpin()
        {
        }

        protected override void Dispose(bool disposing)
        {
        }
    }
}
