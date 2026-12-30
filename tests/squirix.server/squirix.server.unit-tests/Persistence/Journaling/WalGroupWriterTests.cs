using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>WAL file boundaries, policy deadlines and terminal outcomes.</summary>
[Immutable]
public sealed class WalGroupWriterTests
{
    /// <summary>Adaptive delay shrinks on isolated arrivals and grows only up to the configured limit.</summary>
    [Test]
    public async Task Adaptive()
    {
        using var dir = new TempDirectory("wal-adaptive");
        var clock = new FakeTimeProvider();
        var queue = Create(clock);
        var window = new WalFlushWindow(8, 512, TimeSpan.FromMilliseconds(8), true);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, window);
        _ = await Assert.That(owner.Step()).IsEqualTo(Timeout.InfiniteTimeSpan);
        _ = Append(queue);
        _ = await Assert.That(owner.Step()).IsEqualTo(TimeSpan.FromMilliseconds(4));
        clock.Advance(TimeSpan.FromMilliseconds(4));
        _ = owner.Step();
        _ = await Assert.That(window.Delay).IsEqualTo(TimeSpan.FromMilliseconds(2));
        for (var i = 0; i < 3; i++)
        {
            _ = Append(queue);
            _ = Append(queue);
            _ = owner.Step();
            clock.Advance(window.Delay);
            _ = owner.Step();
        }

        _ = await Assert.That(window.Delay).IsEqualTo(TimeSpan.FromMilliseconds(8));
    }

    /// <summary>During sync the next arrival remains outside the sealed range.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ArrivalDuringSync(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-sync");
        var queue = Create(new FakeTimeProvider());
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(8, 512));
        var first = Append(queue);
        var second = Append(queue);
        WalReservation? third = null;
        ulong written = 0;
        ulong durable = 99;
        file.DuringSync = () =>
        {
            written = owner.WrittenThrough;
            durable = owner.DurableThrough;
            third = Append(queue);
        };
        _ = owner.Step();
        _ = await Assert.That(written).IsEqualTo(2UL);
        _ = await Assert.That(durable).IsEqualTo(0UL);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(2UL);
        _ = await Assert.That(await first.Completion).IsEqualTo(1UL);
        _ = await Assert.That(await second.Completion).IsEqualTo(2UL);
        _ = await Assert.That(third!.Completion.IsCompleted).IsFalse();
        _ = await Assert.That(file.Syncs).IsEqualTo(1);
        file.DuringSync = null;
        _ = owner.Step();
        _ = await Assert.That(await third.Completion).IsEqualTo(3UL);
        queue.Close();
        owner.Run();
        _ = await Assert.That(await file.ReplayAsync(1, token)).IsEqualTo(4UL);
    }

    /// <summary>A due deadline wins before the next ready head. Count and byte caps seal early.</summary>
    [Test]
    public async Task Backlog()
    {
        using var dir = new TempDirectory("wal-busy");
        var clock = new FakeTimeProvider();
        var queue = Create(clock);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(4, 126, TimeSpan.FromMilliseconds(10)));
        _ = Append(queue);
        _ = owner.Step();
        clock.Advance(TimeSpan.FromMilliseconds(10));
        var next = Append(queue);
        _ = Append(queue);
        _ = Append(queue);
        _ = owner.Step();
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(1UL);
        _ = await Assert.That(next.Completion.IsCompleted).IsFalse();
        _ = owner.Step();
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(3UL);
        queue.BeginCut();
        _ = owner.Step();
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(4UL);
        _ = await Assert.That(queue.TryReopen()).IsTrue();
    }

    /// <summary>Faults never promote the unconfirmed suffix. Reopen the exact file left by the writer.</summary>
    /// <param name="fault">Injected device operation.</param>
    /// <param name="recovered">Expected next sequence on disk.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments("partial", 2)]
    [Arguments("sync", 4)]
    [Arguments("roll", 2)]
    [Arguments("close", 4)]
    public async Task Failure(string fault, int recovered, CancellationToken token)
    {
        using var dir = new TempDirectory("wal-failure");
        var queue = Create(new FakeTimeProvider(), string.Equals(fault, "roll", StringComparison.Ordinal) ? 105 : 4096);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 512));
        var first = Append(queue);
        _ = owner.Step();
        file.Fault = fault;
        var second = Append(queue);
        var third = Append(queue);
        queue.Close();
        owner.Run();
        _ = await Assert.That(await first.Completion).IsEqualTo(1UL);
        _ = await Assert.That(queue.Failure).IsTypeOf<IOException>();
        _ = await Assert.That(queue.Drained).IsTrue();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(string.Equals(fault, "close", StringComparison.Ordinal) ? 3UL : 1UL);
        _ = await Assert.That(owner.WrittenThrough).IsEqualTo(string.Equals(fault, "close", StringComparison.Ordinal) || string.Equals(fault, "sync", StringComparison.Ordinal) ? 3UL : 1UL);
        _ = await Assert.That(await file.ReplayAsync(1, token)).IsEqualTo(Convert.ToUInt64(recovered));
        if (string.Equals(fault, "close", StringComparison.Ordinal))
        {
            _ = await Assert.That(await second.Completion).IsEqualTo(2UL);
            _ = await Assert.That(await third.Completion).IsEqualTo(3UL);
        }
        else
        {
            await FailedAsync(second);
            await FailedAsync(third);
        }
    }

    /// <summary>A count-limited batch rolls without splitting a multi-record block. Oversize writes bypass staging.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task Roll(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-roll");
        var queue = Create(new FakeTimeProvider(), 110);
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 64, TimeSpan.FromSeconds(1)));
        _ = await Assert.That(queue.TryTake(0, 60, 2, token, out var pair)).IsTrue();
        pair!.Publish([Remove(), Remove()]);
        _ = owner.Step();
        _ = await Assert.That(await pair.Completion).IsEqualTo(2UL);
        var next = Append(queue);
        queue.Close();
        owner.Run();
        _ = await Assert.That(await next.Completion).IsEqualTo(3UL);
        _ = await Assert.That(await file.ReplayAsync(1, token)).IsEqualTo(3UL);
        _ = await Assert.That(await file.ReplayAsync(3, token)).IsEqualTo(4UL);
        _ = await Assert.That(queue.DiskBytes).IsEqualTo(163L);
    }

    /// <summary>Failure covers the sealed range, its deferred successor and the rest of the ready queue.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task SharedFailure(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-shared-failure");
        var queue = Create(new FakeTimeProvider());
        using var file = new Device(dir) { Fault = "sync" };
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(8, 130));
        var pending = new WalReservation[7];
        for (var i = 0; i < pending.Length; i++)
            pending[i] = Append(queue);

        _ = owner.Step();
        _ = await Assert.That(queue.Stopped).IsTrue();
        owner.Run();
        foreach (var item in pending)
            await FailedAsync(item);

        _ = await Assert.That(queue.Drained).IsTrue();
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(owner.DurableThrough).IsEqualTo(0UL);
        _ = await Assert.That(owner.WrittenThrough).IsEqualTo(2UL);
        _ = await Assert.That(await file.ReplayAsync(1, token)).IsEqualTo(3UL);
    }

    /// <summary>A notification between arm and park is retained. Stop drains a taken producer.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task WakeAndStop(CancellationToken token)
    {
        using var dir = new TempDirectory("wal-wake");
        var queue = Create(new FakeTimeProvider());
        using var file = new Device(dir);
        using var owner = new WalGroupWriter(queue, file, file.PathFor, new WalFlushWindow(2, 512, TimeSpan.FromSeconds(10)));
        queue.Arm();
        var first = Append(queue);
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out var pending)).IsTrue();
        await using var thread = ThreadRace.Start(
            (queue, owner),
            static s =>
            {
                s.queue.Wait(Timeout.InfiniteTimeSpan);
                s.owner.Run();
            },
            static s => s.queue.Close(),
            token);
        pending!.Publish([Remove()]);
        _ = await Assert.That(await first.Completion.AsTask().WaitAsync(token)).IsEqualTo(1UL);
        _ = await Assert.That(queue.TryTake(0, 64, 1, token, out var last)).IsTrue();
        queue.Close();
        last!.Publish([Remove()]);
        await thread.Completion.WaitAsync(token);
        _ = await Assert.That(await last.Completion).IsEqualTo(3UL);
        _ = await Assert.That(await pending.Completion).IsEqualTo(2UL);
        _ = await Assert.That(file.Syncs).IsEqualTo(2);
    }

    private static WalReservation Append(WalReadyQueue queue)
    {
        if (!queue.TryTake(0, 64, 1, default, out var item))
            throw new InvalidOperationException("Admission refused.");

        item.Publish([Remove()]);
        return item;
    }

    private static WalReadyQueue Create(TimeProvider clock, long segment = 4096) => new(1, 16, 65536, 65536, segment, clock);

    private static async Task FailedAsync(WalReservation item)
    {
        var completion = item.Completion.AsTask();
        _ = await Assert.That(completion.IsFaulted).IsTrue();
        _ = await Assert.That(completion.Exception?.InnerException).IsTypeOf<IOException>();
    }

    private static JournalRecord Remove() => new() { Operation = JournalOperationKind.Remove, Key = new CacheKey("n", "k") };

    private sealed class Device : IJournalSegmentWriter
    {
        private readonly IJournalSegmentWriter _inner = JournalSegmentWriterFactory.Create();
        private readonly string _directory;

        internal Device(string directory)
        {
            _directory = directory;
        }

        public long Length => _inner.Length;

        internal Action? DuringSync { get; set; }

        internal string? Fault { get; set; }

        internal int Syncs { get; private set; }

        public void Dispose()
        {
            _inner.Dispose();
            if (string.Equals(Fault, "close", StringComparison.Ordinal))
            {
                Fault = null;
                InjectCloseFailure();
            }
        }

        public void FlushToDisk()
        {
            DuringSync?.Invoke();
            if (string.Equals(Fault, "sync", StringComparison.Ordinal))
                throw new IOException("sync");

            _inner.FlushToDisk();
            Syncs++;
        }

        public void OpenSegment(string path, bool append)
        {
            if (string.Equals(Fault, "roll", StringComparison.Ordinal))
                throw new IOException("roll");

            _inner.OpenSegment(path, append);
        }

        public void Truncate(long length) => _inner.Truncate(length);

        public void Write(ReadOnlySpan<byte> buffer, long fileOffset)
        {
            if (string.Equals(Fault, "partial", StringComparison.Ordinal))
            {
                _inner.Write(buffer[..10], fileOffset);
                throw new IOException("partial");
            }

            _inner.Write(buffer, fileOffset);
        }

        internal string PathFor(ulong first) => Path.Join(_directory, first.ToString(System.Globalization.CultureInfo.InvariantCulture));

        internal async Task<ulong> ReplayAsync(ulong first, CancellationToken token)
        {
            await using var input = new MemoryStream(await File.ReadAllBytesAsync(PathFor(first), token), false);
            var groups = new List<JournalRecord[]>();
            return WalBlockScanner.Scan(input, first, true, groups.Add).NextSequence;
        }

        private static void InjectCloseFailure() => throw new IOException("close");
    }
}
