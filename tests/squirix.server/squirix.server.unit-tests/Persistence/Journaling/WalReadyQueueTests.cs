using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Ownership, drain and progress at WAL handoff boundaries.</summary>
[Immutable]
public sealed class WalReadyQueueTests
{
    /// <summary>Cancellation ends at take. A full cut still accepts stop and waits for actual completion.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CutAndStop(CancellationToken token)
    {
        var queue = Create();
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        var first = Take(queue, 0, cancel.Token);
        var second = Take(queue, 1, cancel.Token);
        await cancel.CancelAsync();
        _ = NodeExceptionAssert.For<OperationCanceledException>().Throws((queue, cancel.Token), static pair => Take(pair.queue, 0, pair.Token));
        queue.BeginCut();
        first.Publish([Remove()]);
        second.Abort();
        _ = await Assert.That(queue.TryTake(1, 64, 1, token, out _)).IsFalse();
        _ = await Assert.That(queue.TryReopen()).IsFalse();
        queue.Close();
        var selected = Select(queue);
        _ = await Assert.That(queue.Drained).IsFalse();
        selected.Complete(1, true);
        _ = await Assert.That(await first.Completion).IsEqualTo(1UL);
        _ = await Assert.That(queue.Drained).IsTrue();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(68L);
        _ = await Assert.That(queue.TryReopen()).IsFalse();
        _ = await Assert.That(queue.Stopped).IsTrue();
    }

    /// <summary>Round robin rotates between ready lanes even if the first remains nonempty.</summary>
    [Test]
    public async Task FairSelection()
    {
        var queue = new WalReadyQueue(2, 2, 4096, 4096, 4096, TimeProvider.System);
        var first = Take(queue, 0, CancellationToken.None);
        first.Publish([Remove()]);
        var second = Take(queue, 0, CancellationToken.None);
        second.Publish([Remove()]);
        var other = Take(queue, 1, CancellationToken.None);
        other.Publish([Remove()]);
        Select(queue).Complete(1, true);
        Select(queue).Complete(2, false);
        Select(queue).Complete(3, false);
        _ = await Assert.That(await first.Completion).IsEqualTo(1UL);
        _ = await Assert.That(await other.Completion).IsEqualTo(2UL);
        _ = await Assert.That(await second.Completion).IsEqualTo(3UL);
        _ = await Assert.That(queue.Drained).IsTrue();
    }

    /// <summary>Independent work passes a stalled encoder and remains stable until writer completion.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task IndependentLane(CancellationToken token)
    {
        var queue = Create();
        using var resume = new ManualResetEventSlim();
        var published = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var slow = Take(queue, 0, token);
        var writer = new PausedEntry(resume, token);
        await using var delayed = ThreadRace.Start(
            (slow, writer, resume),
            static s => s.slow.Publish([new JournalRecord { Operation = JournalOperationKind.Put, PutPayload = new JournalPutPayload(s.writer) }]),
            static s => s.resume.Set(),
            token);
        _ = await Task.WhenAny(writer.Started.Task, delayed.Completion).WaitAsync(token);
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out _)).IsFalse();
        var fast = Take(queue, 1, token);
        using var pin = new Pin();
        await using var handoff = ThreadRace.Start(
            (fast, pin, published, resume, token),
            static s =>
            {
                s.fast.Publish([Remove()], tailOwner: s.pin);
                s.published.SetResult();
                s.resume.Wait(s.token);
            },
            static s => s.resume.Set(),
            token);
        _ = await Task.WhenAny(published.Task, handoff.Completion).WaitAsync(token);
        var next = Select(queue);
        _ = await Assert.That(ReferenceEquals(next, fast)).IsTrue();
        _ = await Assert.That(pin.Returns).IsEqualTo(0);
        var buffer = PayloadBuffer.Rent(27);
        try
        {
            buffer.AsSpan().Fill(255);
            await using var file = new MemoryStream();
            file.Write(WalBlockHeader.Segment);
            next.Block.WriteTo(file, 1);
            var groups = new List<JournalRecord[]>();
            _ = WalBlockScanner.Scan(file, 1, false, groups.Add);
            _ = await Assert.That(groups[0][0].Key).IsEqualTo(Remove().Key);
            _ = await Assert.That(fast.Completion.IsCompleted).IsFalse();
            next.Complete(1, true);
            _ = await Assert.That(pin.Returns).IsEqualTo(1);
        }
        finally
        {
            PayloadBuffer.Release(buffer);
        }

        resume.Set();
        await handoff.Completion.WaitAsync(token);
        await delayed.Completion.WaitAsync(token);
        Select(queue).Complete(2, false);
        _ = await Assert.That(await slow.Completion).IsEqualTo(2UL);
        _ = await Assert.That(queue.Drained).IsTrue();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
    }

    /// <summary>A large immutable tail stays charged and reaches the writer without a copy.</summary>
    /// <param name="leased">Whether the producer supplies a separate lifetime lease.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task LargeSegmentedBlock(bool leased, CancellationToken token)
    {
        const int bound = PreparedWalBlock.MaxGroupBytes + 512;
        var queue = new WalReadyQueue(1, 1, WalReservation.MemoryBound(bound, 1), bound + 41, bound + 41, TimeProvider.System);
        var offset = leased ? 0 : DistributedCachePolicy.HeaderLength;
        var data = new byte[offset + PreparedWalBlock.MaxGroupBytes + 1];
        data[^1] = 42;
        var value = leased ? StoredValue.FromBinary(data) : StoredValue.FromPayloadSuffix(StoredValueKind.Binary, data, offset);
        var entry = new NodeCacheEntry<StoredValue>(value);
        var record = new JournalRecord
        {
            Operation = JournalOperationKind.Put,
            Key = CacheKey.Default("large"),
            PutPayload = new JournalPutPayload(PreparedJournalEntryBase.From(entry)),
        };
        using var pin = new Pin();
        _ = await Assert.That(queue.TryTake(0, bound, 1, token, out var taken)).IsTrue();
        if (leased)
            taken!.Publish([record], tailOwner: pin);
        else
            taken!.PublishPut(record.Key, record.PutPayload);

        var selected = Select(queue);
        _ = await Assert.That(queue.MemoryBytes).IsGreaterThan(data.Length);
        _ = await Assert.That(queue.MemoryBytes).IsLessThan(bound);
        _ = await Assert.That(pin.Returns).IsEqualTo(0);
        await using var file = new TailStream(value.Memory, selected.Block.TotalLength);
        selected.Block.WriteTo(file, 1);
        _ = await Assert.That(file.SawOriginal).IsTrue();
        _ = await Assert.That(file.GetBuffer()[Convert.ToInt32(file.Length) - 9]).IsEqualTo(byte.CreateChecked(42));
        selected.Complete(1, true);
        _ = await Assert.That(pin.Returns).IsEqualTo(leased ? 1 : 0);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
    }

    /// <summary>Even the smallest owned values reach the writer directly and produce identical batched bytes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ImmutableValues(CancellationToken token)
    {
        await CheckTailAsync(StoredValue.FromBinary([42]), token);
        await CheckTailAsync(StoredValue.FromText("hello"), token);
        await CheckTailAsync(StoredValue.FromOwnedJson([123, 125]), token);
        var json = JsonUtf8Value.FromOwned(new byte[] { 91, 93 });
        var entry = new NodeCacheEntry<object?>(json);
        using var prepared = PreparedJournalValue.Create(json);
        await CheckTailAsync(PreparedJournalEntryBase.WithValue(entry, prepared), json.Bytes, JournalEntryPayloadKit.Encode(entry), token);
        var encoded = PreparedJournalEntryBase.From(entry);
        var payload = new JournalPutPayload(encoded);
        _ = await Assert.That(payload.Segmented).IsNotNull();
        await CheckTailAsync(encoded, payload.Segmented!.ImmutableTail, JournalEntryPayloadKit.Encode(entry), token);
    }

    /// <summary>Neither a reusable page nor an oversized backing array should be retained by a small put.</summary>
    /// <param name="page">Use a reusable page instead of an owned suffix.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task DetachedValue(bool page, CancellationToken token)
    {
        var bytes = new byte[4096];
        bytes[^1] = 42;
        var value = page
            ? StoredValue.FromPage(StoredValueKind.Binary, bytes, 0, bytes.Length)
            : StoredValue.FromPayloadSuffix(StoredValueKind.Binary, bytes, bytes.Length - 1);
        var entry = new NodeCacheEntry<StoredValue>(value);
        var queue = new WalReadyQueue(1, 1, 32768, 16384, 16384, TimeProvider.System);
        var payload = new JournalPutPayload(PreparedJournalEntryBase.From(entry));
        _ = await Assert.That(queue.TryTake(0, payload.Length + 512, 1, token, out var item)).IsTrue();
        item!.PublishPut(CacheKey.Default("k"), in payload);
        var selected = Select(queue);
        if (page)
            bytes.AsSpan().Clear();
        else
            _ = await Assert.That(queue.MemoryBytes).IsLessThan(bytes.Length);

        await using var file = new TailStream(value.Memory, selected.Block.TotalLength);
        selected.Block.WriteTo(file, 1);
        _ = await Assert.That(file.SawOriginal).IsFalse();
        _ = await Assert.That(file.GetBuffer()[selected.Block.TotalLength - WalBlockHeader.TrailerSize - 1]).IsEqualTo(byte.CreateChecked(42));
        selected.Complete(1, true);
    }

    /// <summary>An encoded buffer may be reused by its caller as soon as publication returns.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReusedEncodedBuffer(CancellationToken token)
    {
        var queue = Create();
        var bytes = JournalEntryPayloadKit.EncodePut(42);
        _ = await Assert.That(queue.TryTake(0, 512, 1, token, out var taken)).IsTrue();
        taken!.PublishPut(CacheKey.Default("k"), bytes);
        bytes.AsSpan().Clear();
        var selected = Select(queue);
        await using var file = new MemoryStream();
        file.Write(WalBlockHeader.Segment);
        selected.Block.WriteTo(file, 1);
        selected.Complete(1, true);
        var groups = new List<JournalRecord[]>();
        _ = WalBlockScanner.Scan(file, 1, false, groups.Add);
        _ = await Assert.That(groups[0][0].PutEntryBytes.Span.SequenceEqual(JournalEntryPayloadKit.EncodePut(42))).IsTrue();
    }

    /// <summary>Credits include scratch space, rounded buffers, roll headers and durable bytes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task Limits(CancellationToken token)
    {
        var bound = WalReservation.MemoryBound(64, 1);
        var queue = new WalReadyQueue(2, 1, bound + 32, 173, 105, TimeProvider.System);
        var first = Take(queue, 0, token);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(bound);
        _ = await Assert.That(queue.TryTake(1, 64, 1, token, out _)).IsFalse();
        first.Publish([Remove()]);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(32L);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(68L);
        var second = Take(queue, 1, token);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(173L);
        second.Abort();
        Select(queue).Complete(1, false);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(63L);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws((queue, token), static s => s.queue.TryTake(1, 65, 1, s.token, out _));
        var quota = new WalReadyQueue(2, 1, 4096, 105, 105, TimeProvider.System);
        var taken = Take(quota, 0, token);
        _ = await Assert.That(quota.TryTake(1, 64, 1, token, out _)).IsFalse();
        _ = await Assert.That(quota.MemoryBytes).IsEqualTo(bound);
        taken.Abort();
        _ = await Assert.That(quota.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(quota.DiskBytes).IsEqualTo(0L);
    }

    /// <summary>Rejected and failed work cannot leak leases or complete twice.</summary>
    [Test]
    public async Task ReleaseOnFailure()
    {
        var queue = Create();
        var taken = Take(queue, 0, CancellationToken.None);
        using var pin = new Pin();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((taken, pin), static s => s.taken.Publish([Remove(), Remove()], tailOwner: s.pin));
        _ = await Assert.That(pin.Returns).IsEqualTo(1);
        var next = Take(queue, 0, CancellationToken.None);
        next.Publish([Remove()], tailOwner: pin);
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(taken, static item => item.Abort());
        var selected = Select(queue);
        var block = selected.Block;
        var delayed = Take(queue, 1, CancellationToken.None);
        selected.Fail(new IOException("Disk failure."));
        delayed.Publish([Remove()], 98);
        _ = await Assert.That(queue.TrySelect(0, out _)).IsFalse();
        await CheckFailureAsync(delayed);
        await CheckFailureAsync(next);
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(selected, static item => item.Complete(9, false));
        _ = NodeExceptionAssert.For<ObjectDisposedException>().Throws(block, static value => value.WriteTo(Stream.Null, 1));
        _ = await Assert.That(pin.Returns).IsEqualTo(2);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.Stopped).IsTrue();
        _ = await Assert.That(queue.Drained).IsTrue();
    }

    /// <summary>Reuse a bounded ring and skip a lane until its prerequisite is durable.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task WrapAndDependencies(CancellationToken token)
    {
        var queue = new WalReadyQueue(2, 2, 4096, 100000, 4096, TimeProvider.System);
        for (ulong i = 0; i < 100; i++)
        {
            var a = Take(queue, 0, token);
            a.Publish([Remove()], i + 1);
            var b = Take(queue, 0, token);
            b.Publish([Remove()]);
            var c = Take(queue, 1, token);
            c.Publish([Remove()]);
            _ = await Assert.That(queue.TryTake(0, 64, 1, token, out _)).IsFalse();
            _ = await Assert.That(queue.TrySelect(i, out var first)).IsTrue();
            _ = await Assert.That(ReferenceEquals(first, c)).IsTrue();
            first!.Complete(i + 1, false);
            _ = await Assert.That(queue.TrySelect(i, out _)).IsFalse();
            var second = Select(queue);
            _ = await Assert.That(ReferenceEquals(second, a)).IsTrue();
            second.Complete(i + 2, false);
            var third = Select(queue);
            _ = await Assert.That(ReferenceEquals(third, b)).IsTrue();
            third.Complete(i + 3, false);
            _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(a, static item => item.Abort());
        }

        queue.BeginCut();
        _ = await Assert.That(queue.TryReopen()).IsTrue();
        Take(queue, 0, token).Abort();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.Drained).IsTrue();
    }

    private static async Task CheckFailureAsync(WalReservation item)
    {
        var completion = item.Completion.AsTask();
        _ = await Assert.That(completion.IsFaulted).IsTrue();
        _ = await Assert.That(completion.Exception?.InnerException).IsTypeOf<IOException>();
    }

    private static Task CheckTailAsync(StoredValue value, CancellationToken token)
    {
        var entry = new NodeCacheEntry<StoredValue>(value);
        return CheckTailAsync(PreparedJournalEntryBase.From(entry), value.Memory, JournalEntryPayloadKit.Encode(entry), token);
    }

    private static async Task CheckTailAsync(PreparedJournalEntryBase prepared, ReadOnlyMemory<byte> tail, byte[] expected, CancellationToken token)
    {
        var queue = Create();
        _ = await Assert.That(queue.TryTake(0, 512, 1, token, out var taken)).IsTrue();
        taken!.PublishPut(CacheKey.Default("k"), new JournalPutPayload(prepared));
        var selected = Select(queue);
        var block = selected.Block;
        await using var file = new TailStream(tail, block.TotalLength);
        block.WriteTo(file, 1);
        _ = await Assert.That(file.SawOriginal).IsTrue();
        var batch = new byte[block.TotalLength];
        block.CopyTo(batch, 1);
        _ = await Assert.That(batch.AsSpan().SequenceEqual(file.GetBuffer())).IsTrue();
        var offset = batch.Length - WalBlockHeader.TrailerSize - expected.Length;
        _ = await Assert.That(batch.AsSpan(offset, expected.Length).SequenceEqual(expected)).IsTrue();
        selected.Complete(1, true);
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
    }

    private static WalReadyQueue Create() => new(2, 1, 4096, 4096, 4096, TimeProvider.System);

    private static JournalRecord Remove() => new() { Operation = JournalOperationKind.Remove, Key = new CacheKey("n", "k") };

    private static WalReservation Select(WalReadyQueue queue) =>
        queue.TrySelect(ulong.MaxValue, out var item) ? item : throw new InvalidOperationException("Expected a ready block.");

    private static WalReservation Take(WalReadyQueue queue, int lane, CancellationToken token) =>
        queue.TryTake(lane, 64, 1, token, out var item) ? item : throw new InvalidOperationException("Expected a reservation.");

    private sealed class PausedEntry : IJournalEntryWriter
    {
        private readonly ManualResetEventSlim _resume;
        private readonly CancellationToken _token;

        internal PausedEntry(ManualResetEventSlim resume, CancellationToken token)
        {
            _resume = resume;
            _token = token;
        }

        internal TaskCompletionSource Started { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public int GetEncodedLength() => 1;

        public int WriteTo(Span<byte> destination)
        {
            Started.SetResult();
            _resume.Wait(_token);
            destination[0] = 1;
            return 1;
        }
    }

    private sealed class TailStream : MemoryStream
    {
        private readonly ReadOnlyMemory<byte> _original;

        internal TailStream(ReadOnlyMemory<byte> original, int capacity)
            : base(capacity)
        {
            _original = original;
        }

        internal bool SawOriginal { get; private set; }

        public override void Write(ReadOnlySpan<byte> buffer)
        {
            SawOriginal |= buffer == _original.Span;
            base.Write(buffer);
        }
    }

    private sealed class Pin : IDisposable
    {
        internal int Returns { get; private set; }

        public void Dispose() => Returns++;
    }
}
