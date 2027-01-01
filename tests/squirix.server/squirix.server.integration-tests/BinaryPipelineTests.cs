using System;
using System.Buffers.Binary;
using System.Net.Security;
using System.Net.Sockets;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests;

/// <summary>Exercises session dependencies through the TLS endpoint.</summary>
public sealed class BinaryPipelineTests : NodeIntegrationTestBase
{
    /// <summary>Adjacent writes share a put. A subsequent read must observe the value before the next write.</summary>
    /// <param name="conditional">Issue a dependent add instead of the second blind write.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AdjacentWritesSharePut(bool conditional, CancellationToken token)
    {
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var resume = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var calls = 0;
        var observer = new BinaryCallObserver(
            async call =>
            {
                if (Interlocked.Increment(ref calls) == 3)
                {
                    entered.SetResult();
                    await resume.Task.WaitAsync(call.RequestAborted);
                }
            },
            static () => { });
        var options = new IntegrationStartOptions
        {
            PersistenceOptions = new PersistenceOptions(),
            ServicesConfigure = services => services.AddSingleton(observer),
        };
        await using var cluster = await StartClusterAsync("adjacent", options, token);
        var node = cluster["adjacent"];
        var journal = node.GetRequiredService<IJournalCoordinator>();
        var executor = node.GetRequiredService<DurableMutationExecutor>();
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await using var stream = await ConnectAsync(socket, node.Uri, token);
        var pause = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = executor.ReadUnderMutationLockAsync(CacheKey.Default("a"), pause, static (source, _, ct) => new ValueTask<bool>(source.Task.WaitAsync(ct)), token);
        var before = journal.NextSequence;
        try
        {
            await stream.WriteAsync(Set(1, "a"), token);
            await stream.WriteAsync(conditional ? Add() : Set(2, "a"), token);
            await stream.WriteAsync(Set(3, "a"), token);
            await stream.WriteAsync(Frame(4, BinaryOperation.GetValue, Get("a"), 30000), token);
            await stream.WriteAsync(Set(5, "a"), token);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(journal.NextSequence).IsEqualTo(before);
            pause.SetResult(true);
            await CheckBatchAsync(stream, 1, 2, conditional, token);
            _ = await Assert.That(journal.NextSequence - before).IsEqualTo(1UL);
        }
        finally
        {
            _ = pause.TrySetResult(true);
            resume.SetResult();
            _ = await held;
        }

        await CheckBatchAsync(stream, 3, 5, false, token);
        _ = await Assert.That(journal.NextSequence - before).IsEqualTo(3UL);
    }

    /// <summary>Preparation overlaps a stalled write but publication and reads retain the prefix.</summary>
    /// <param name="fragment">Split the body across TLS records and expire a middle frame.</param>
    /// <param name="repeat">Queue another write to the stalled key before submitting B.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false, false)]
    [Arguments(true, false)]
    [Arguments(false, true)]
    public async Task OrderedVisibility(bool fragment, bool repeat, CancellationToken token)
    {
        var stall = new Stall();
        var options = new IntegrationStartOptions
        {
            PersistenceOptions = new PersistenceOptions(),
            ServicesConfigure = services => services.AddSingleton(stall.Observer),
        };
        await using var cluster = await StartClusterAsync("prefix", options, token);
        var uri = cluster["prefix"].Uri;
        using var channel = CreateBinaryChannel(uri);
        var client = new CacheWireClient(channel);
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await using var stream = await ConnectAsync(socket, uri, token);
        try
        {
            await stream.WriteAsync(Set(1, "a"), token);
            await stall.Started.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            if (fragment)
                await stream.WriteAsync(Set(2, "expired", 0), token);
            if (repeat)
                await stream.WriteAsync(Set(2, "a"), token);
            var second = Set(3, "b");
            var split = fragment ? Frames.RequestBytes + 1 : 0;
            if (fragment)
                await stream.WriteAsync(second.AsMemory(0, split), token);
            await stream.WriteAsync(second.AsMemory(split), token);
            await stream.WriteAsync(Frame(4, BinaryOperation.GetValue, Get("b"), 30000), token);
            await stall.Prepared.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(stall.PreparedA).IsEqualTo(1);
            foreach (var key in new[] { "a", "b" })
                _ = await Assert.That((await client.GetValueAsync(Get(key), cancellationToken: token)).Found).IsFalse();
        }
        finally
        {
            stall.Release.SetResult();
        }

        await VerifyRepliesAsync(stream, fragment, repeat, token);
        var final = await client.GetValueAsync(Get("a"), cancellationToken: token);
        _ = await Assert.That(final.Found).IsTrue();
        _ = await Assert.That(BitConverter.ToInt32(final.Value!.BinaryValue.Span)).IsEqualTo(repeat ? 2 : 1);
        _ = await Assert.That(stall.PreparedA).IsEqualTo(repeat ? 2 : 1);
        _ = await Assert.That((await client.GetValueAsync(Get("expired"), cancellationToken: token)).Found).IsFalse();
    }

    /// <summary>Both sets are prepared before admission resumes. Each retains its own record in a single flush.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task DistinctSetsShareSync(CancellationToken token)
    {
        var stall = new Stall();
        var options = new IntegrationStartOptions
        {
            PersistenceOptions = new PersistenceOptions
            {
                JournalGroupCommitMaxWait = TimeSpan.FromMilliseconds(100),
                JournalGroupCommitMaxBatch = 2,
            },
            ServicesConfigure = services => services.AddSingleton(stall.Observer),
        };
        await using var cluster = await StartClusterAsync("shared", options, token);
        var node = cluster["shared"];
        var journal = await Assert.That(node.GetRequiredService<JournalCoordinatorHost>().Coordinator).IsTypeOf<WalCoordinator>();
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await using var stream = await ConnectAsync(socket, node.Uri, token);
        var before = journal!.NextSequence;
        var syncs = journal.FlushCount;
        try
        {
            await stream.WriteAsync(Set(1, "a"), token);
            await stall.Started.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            await stream.WriteAsync(Set(2, "b"), token);
            await stall.Prepared.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(journal.NextSequence).IsEqualTo(before);
        }
        finally
        {
            stall.Release.SetResult();
        }

        await CheckBatchAsync(stream, 1, 2, false, token);
        _ = await Assert.That(journal.NextSequence - before).IsEqualTo(2UL);
        _ = await Assert.That(journal.FlushCount - syncs).IsEqualTo(1L);
        await CheckPairAsync(node.Uri, token);
    }

    /// <summary>Closing a TLS connection after handoff cannot revoke either queued set.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task DisconnectAfterHandoff(CancellationToken token)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UtcNow);
        var tail = new TaskCompletionSource<(SessionWrite.Link Link, CancellationToken Abort)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var drained = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var exits = 0;
        var observer = new BinaryCallObserver(
            context =>
            {
                if (context.Write is { SessionOrder: not null } write)
                    _ = tail.TrySetResult((write.Submitted, context.RequestAborted));
                return ValueTask.CompletedTask;
            },
            () =>
            {
                if (Interlocked.Increment(ref exits) == 2)
                    drained.SetResult();
            });
        var options = new IntegrationStartOptions
        {
            PersistenceOptions = new PersistenceOptions
            {
                JournalGroupCommitMaxWait = TimeSpan.FromMilliseconds(100),
                JournalGroupCommitMaxBatch = 32,
            },
            TimeProvider = clock,
            ServicesConfigure = services => services.AddSingleton(observer),
        };
        await using var cluster = await StartClusterAsync("disconnect", options, token);
        var node = cluster["disconnect"];
        var journal = await Assert.That(node.GetRequiredService<JournalCoordinatorHost>().Coordinator).IsTypeOf<WalCoordinator>();
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await using var stream = await ConnectAsync(socket, node.Uri, token);
        var before = journal!.NextSequence;
        var syncs = journal.FlushCount;
        var bound = TimeSpan.FromSeconds(5);
        await stream.WriteAsync(Set(1, "a"), token);
        await stream.WriteAsync(Set(2, "b"), token);
        try
        {
            var (link, abort) = await tail.Task.WaitAsync(bound, TimeProvider.System, token);
            _ = await link.WaitForLaneAsync().WaitAsync(bound, TimeProvider.System, token);
            var closed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var registration = abort.Register(static state => (state as TaskCompletionSource)!.SetResult(), closed);
            socket.Close(0);
            await closed.Task.WaitAsync(bound, TimeProvider.System, token);
            await journal.WaitUntilAsync(BothStaged, bound, TimeProvider.System, token);
            _ = await Assert.That(journal.NextSequence).IsEqualTo(before);
        }
        finally
        {
            clock.Advance(TimeSpan.FromMilliseconds(100));
        }

        await drained.Task.WaitAsync(bound, TimeProvider.System, token);
        _ = await Assert.That(journal.NextSequence - before).IsEqualTo(2UL);
        _ = await Assert.That(journal.FlushCount - syncs).IsEqualTo(1L);
        _ = await Assert.That(journal.ReadyQueue.Outstanding).IsEqualTo(0);
        _ = await Assert.That(journal.ReadyQueue.MemoryBytes).IsEqualTo(0L);
        await CheckPairAsync(node.Uri, token);
    }

    /// <summary>A repeated key and a read split consecutive sets without hiding the intermediate value.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RepeatedKeyAndRead(CancellationToken token)
    {
        var options = new IntegrationStartOptions { PersistenceOptions = new PersistenceOptions() };
        await using var cluster = await StartClusterAsync("split", options, token);
        var node = cluster["split"];
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await using var stream = await ConnectAsync(socket, node.Uri, token);
        var journal = node.GetRequiredService<IJournalCoordinator>();
        var before = journal.NextSequence;
        await stream.WriteAsync(Set(1, "a"), token);
        await stream.WriteAsync(Set(2, "b"), token);
        await stream.WriteAsync(Set(3, "a"), token);
        await stream.WriteAsync(Frame(4, BinaryOperation.GetValue, Get("a"), 30000), token);
        await stream.WriteAsync(Set(5, "a"), token);
        await CheckBatchAsync(stream, 1, 5, false, token);
        _ = await Assert.That(journal.NextSequence - before).IsEqualTo(4UL);
        using var channel = CreateBinaryChannel(node.Uri);
        var value = await new CacheWireClient(channel).GetValueAsync(Get("a"), cancellationToken: token);
        _ = await Assert.That(BitConverter.ToInt32(value.Value!.BinaryValue.Span)).IsEqualTo(5);
    }

    /// <summary>Opposing key orders drain across multiple full connection windows.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task OppositeOrdersDrain(CancellationToken token)
    {
        var options = new IntegrationStartOptions { PersistenceOptions = new PersistenceOptions() };
        await using var cluster = await StartClusterAsync("reverse", options, token);
        var uri = cluster["reverse"].Uri;
        await Task.WhenAll(DrainAsync(uri, "a", "b", token), DrainAsync(uri, "b", "a", token));
    }

    private static byte[] Add() => Frame(
        2,
        BinaryOperation.TryAddEntry,
        new TryAddEntryAsyncRequest
        {
            CacheName = "default",
            Key = "a",
            Entry = new CacheEntryWire { Value = new CacheValue { BinaryValue = BitConverter.GetBytes(2) } },
        },
        30000);

    private static async Task CheckPairAsync(Uri uri, CancellationToken token)
    {
        using var channel = CreateBinaryChannel(uri);
        var client = new CacheWireClient(channel);
        foreach (var key in new[] { "a", "b" })
        {
            var value = await client.GetValueAsync(Get(key), cancellationToken: token);
            _ = await Assert.That(value.Found).IsTrue();
            _ = await Assert.That(BitConverter.ToInt32(value.Value!.BinaryValue.Span)).IsEqualTo(key[0] - 'a' + 1);
        }
    }

    private static async Task CheckBatchAsync(SslStream stream, int first, int last, bool conditional, CancellationToken token)
    {
        var seen = new bool[last + 1];
        var header = GC.AllocateUninitializedArray<byte>(Frames.ReplyBytes);
        for (var i = first; i <= last; i++)
        {
            await stream.ReadExactlyAsync(header, token);
            var (id, size, status) = Frames.ReadReply(header);
            _ = await Assert.That(id).IsGreaterThanOrEqualTo(first);
            _ = await Assert.That(seen[id]).IsFalse();
            seen[id] = true;
            _ = await Assert.That(status).IsEqualTo(0);
            var body = new byte[size];
            await stream.ReadExactlyAsync(body, token);
            if (conditional && id == 2)
                _ = await Assert.That(TryAddAsyncResponse.Parser.ParseFrom(body).Added).IsFalse();
            if (id == 4)
            {
                var result = GetValueAsyncResponse.Parser.ParseFrom(body);
                _ = await Assert.That(result.Found).IsTrue();
                _ = await Assert.That(BitConverter.ToInt32(result.Value!.BinaryValue.Span)).IsEqualTo(3);
            }
        }
    }

    private static async Task<SslStream> ConnectAsync(Socket socket, Uri uri, CancellationToken token)
    {
        await socket.ConnectAsync(uri.IdnHost, uri.Port, token);
        var stream = new SslStream(new NetworkStream(socket, false));
        var tls = LoopbackHttp.CreateTlsOptions();
        tls.TargetHost = uri.IdnHost;
        await stream.AuthenticateAsClientAsync(tls, token);
        var hello = GC.AllocateUninitializedArray<byte>(Frames.PrefaceBytes);
        BinaryPrimitives.WriteUInt32BigEndian(hello, Frames.Preface);
        hello[4] = Frames.ExtendedMode;
        await stream.WriteAsync(hello, token);
        await stream.ReadExactlyAsync(hello.AsMemory(0, 1), token);
        _ = await Assert.That(hello[0] is Frames.Accepted or Frames.AcceptedWithMutationReplay).IsTrue();
        return stream;
    }

    private static async Task DrainAsync(Uri uri, string first, string second, CancellationToken token)
    {
        using var socket = new Socket(SocketType.Stream, ProtocolType.Tcp) { NoDelay = true };
        await using var stream = await ConnectAsync(socket, uri, token);
        var seen = new bool[64];
        for (var i = 0; i < seen.Length; i++)
            await stream.WriteAsync(Set(i + 1, i % 2 == 0 ? first : second), token);
        var header = GC.AllocateUninitializedArray<byte>(Frames.ReplyBytes);
        for (var i = 0; i < seen.Length; i++)
        {
            await stream.ReadExactlyAsync(header, token);
            var (id, size, status) = Frames.ReadReply(header);
            _ = await Assert.That(status).IsEqualTo(0);
            _ = await Assert.That(size).IsEqualTo(0);
            _ = await Assert.That(seen[id - 1]).IsFalse();
            seen[id - 1] = true;
        }
    }

    private static byte[] Frame(int id, BinaryOperation operation, WireMessage message, int timeout)
    {
        var size = message.CalculateSize();
        var bytes = new byte[Frames.RequestBytes + size];
        Frames.WriteRequestMessage(bytes, id, size, (Unsafe.BitCast<BinaryOperation, int>(operation) << 16) | timeout, message);
        return bytes;
    }

    private static GetValueAsyncRequest Get(string key) => new() { CacheName = "default", Key = key };

    private static byte[] Set(int id, string key, int timeout = 30000) => Frame(
        id,
        BinaryOperation.SetEntry,
        new SetEntryAsyncRequest
        {
            CacheName = "default",
            Key = key,
            Entry = new CacheEntryWire { Value = new CacheValue { BinaryValue = BitConverter.GetBytes(id) } },
        },
        timeout);

    private static async Task VerifyRepliesAsync(SslStream stream, bool rejected, bool repeat, CancellationToken token)
    {
        var header = GC.AllocateUninitializedArray<byte>(Frames.ReplyBytes);
        var seen = new bool[] { true, false, !rejected && !repeat, false, false };
        for (var i = 0; i < (rejected || repeat ? 4 : 3); i++)
        {
            await stream.ReadExactlyAsync(header, token);
            var (id, size, status) = Frames.ReadReply(header);
            _ = await Assert.That(seen[id]).IsFalse();
            seen[id] = true;
            _ = await Assert.That(status).IsEqualTo(id == 2 && rejected ? Unsafe.BitCast<FrameStatus, int>(FrameStatus.DeadlineExceeded) : 0);
            var body = new byte[size];
            await stream.ReadExactlyAsync(body, token);
            if (id == 4)
            {
                var result = GetValueAsyncResponse.Parser.ParseFrom(body);
                _ = await Assert.That(result.Found).IsTrue();
                _ = await Assert.That(BitConverter.ToInt32(result.Value!.BinaryValue.Span)).IsEqualTo(3);
            }
        }
    }

    /// <summary>Handoff publishes to the lane. Expiring the window before selection can split the two writes.</summary>
    /// <param name="journal">The node's WAL coordinator.</param>
    /// <returns>Whether both records are in the writer's current batch.</returns>
    private static bool BothStaged(WalCoordinator journal) => Volatile.Read(ref StagedRecords(Writer(journal))) == 2;

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_writer")]
    private static extern ref WalGroupWriter Writer(WalCoordinator journal);

    [UnsafeAccessor(UnsafeAccessorKind.Field, Name = "_records")]
    private static extern ref int StagedRecords(WalGroupWriter writer);

    private sealed class Stall
    {
        private int _preparedA;

        internal BinaryCallObserver Observer => new(EnterAsync, static () => { })
        {
            Prepared = key =>
            {
                if (string.Equals(key, "b", StringComparison.Ordinal))
                    Prepared.SetResult();
                if (string.Equals(key, "a", StringComparison.Ordinal))
                    _ = Interlocked.Increment(ref _preparedA);
            },
        };

        internal TaskCompletionSource Prepared { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal int PreparedA => Volatile.Read(ref _preparedA);

        internal TaskCompletionSource Release { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        private ValueTask EnterAsync(CacheRequestContext context) => Started.TrySetResult() ? new ValueTask(Release.Task.WaitAsync(context.RequestAborted)) : ValueTask.CompletedTask;
    }
}
