using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Threading;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Exercises a queued FIFO prefix over the real journal and Acorin.</summary>
public sealed class CombinedMutationTests : IsolatedStorageTestBase
{
    private static readonly CacheKey Key = CacheKey.Default("combined");
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    /// <summary>Verify the exact physical put and sync count on both sides of the group limit.</summary>
    /// <param name="count">Queued writes.</param>
    /// <param name="groups">Expected physical groups.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(100, 1UL)]
    [Arguments(129, 2UL)]
    public async Task HotKeyReplay(int count, ulong groups, CancellationToken token)
    {
        using var ledger = CreateLedger(Dir);
        using var device = new StallableJournalSegmentWriter();
        await using var journal = await OpenAsync(Dir, ledger, device, token);
        var state = new Fixture(journal, TimeProvider.System);
        await state.SetAsync("warm", token);
        var before = journal.NextSequence;
        var flushes = device.FlushCount;
        device.Flush.Arm();
        var first = state.SetAsync("blocked", token);
        var writes = new Task[count];
        var last = (count - 1).ToString(System.Globalization.CultureInfo.InvariantCulture);
        try
        {
            await device.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            for (var i = 0; i < writes.Length; i++)
                writes[i] = state.SetAsync(i.ToString(System.Globalization.CultureInfo.InvariantCulture), token);
            foreach (var write in writes)
                _ = await Assert.That(write.IsCompleted).IsFalse();
            _ = await Assert.That(state.Read(token)?.Value).IsEqualTo("warm");
        }
        finally
        {
            device.ReleaseAll();
        }

        await first.WaitAsync(Bound, TimeProvider.System, token);
        await Task.WhenAll(writes).WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(journal.NextSequence - before).IsEqualTo(groups + 1);
        _ = await Assert.That(device.FlushCount - flushes).IsEqualTo(int.CreateChecked(groups + 1));
        _ = await Assert.That(state.Read(token)?.Value).IsEqualTo(last);
        _ = await Assert.That(state.Executor.HeldKeyCount).IsEqualTo(0);
        await journal.StopAsync();
        var recovered = await new JournalReplayKit(Dir, true).RecoverAsync(TimeProvider.System, token);
        _ = await Assert.That(recovered.GetEntry(Key, token)?.Value).IsEqualTo(last);
    }

    /// <summary>A projected negative result shares the durability and failure boundary of its put.</summary>
    /// <param name="fail">Fail the disk sync.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DependentResult(bool fail, CancellationToken token)
    {
        using var ledger = CreateLedger(Dir);
        using var device = new StallableJournalSegmentWriter();
        await using var journal = await OpenAsync(Dir, ledger, device, token);
        var trace = new WriteTrace();
        await using var traced = new TracingJournalCoordinatorDecorator(journal, trace);
        var state = new Fixture(traced, TimeProvider.System);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        var pause = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = state.HoldAsync(pause, token);
        var set = state.SetAsync("one", cancel.Token);
        var add = state.AddAsync("two", token);
        device.Flush.Arm();
        pause.SetResult(true);
        _ = await held;
        try
        {
            await device.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(trace.Started).IsEqualTo(1);
            _ = await Assert.That(trace.Finished).IsEqualTo(0);
            await cancel.CancelAsync();
            _ = await Assert.That(set.IsCompleted).IsFalse();
            _ = await Assert.That(add.IsCompleted).IsFalse();
            _ = await Assert.That(state.Read(token)).IsNull();
            if (fail)
                device.Flush.ReleaseWithFailure(new IOException("shared sync failed"));
        }
        finally
        {
            device.ReleaseAll();
        }

        if (fail)
        {
            foreach (var task in new Task[] { set, add })
            {
                var error = await NodeAsyncAssert.ThrowsAsync<SquirixException>(task, Bound, TimeProvider.System, token);
                _ = await Assert.That(error.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
            }

            _ = await Assert.That(state.Read(token)).IsNull();
        }
        else
        {
            await set.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(await add.WaitAsync(Bound, TimeProvider.System, token)).IsFalse();
            _ = await Assert.That(state.Read(token)?.Value).IsEqualTo("one");
        }

        _ = await Assert.That(trace.Started).IsEqualTo(1);
        _ = await Assert.That(trace.Finished).IsEqualTo(1);
        _ = await Assert.That(trace.Failed).IsEqualTo(fail);
    }

    /// <summary>A failed flush faults each active call independently and preserves an early cancellation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task IsolatedCommitFailures(CancellationToken token)
    {
        using var ledger = CreateLedger(Dir);
        using var device = new StallableJournalSegmentWriter();
        await using var journal = await OpenAsync(Dir, ledger, device, token);
        var state = new Fixture(journal, TimeProvider.System);
        using var cancel = new CancellationTokenSource();
        var pause = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = state.HoldAsync(pause, token);
        var first = state.SetAsync("first", token);
        var cancelled = state.SetAsync("cancelled", cancel.Token);
        var next = state.SetAsync("next", token);
        var add = state.AddAsync("dependent", token);
        await cancel.CancelAsync();
        device.Flush.Arm();
        pause.SetResult(true);
        _ = await held;
        try
        {
            await device.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            device.Flush.ReleaseWithFailure(new IOException("shared sync failed"));
        }
        finally
        {
            device.ReleaseAll();
        }

        var cancellation = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(cancelled, Bound, TimeProvider.System, token);
        _ = await Assert.That(cancellation.CancellationToken).IsEqualTo(cancel.Token);
        var failures = new HashSet<SquirixException>(ReferenceEqualityComparer.Instance);
        foreach (var write in new[] { first, next, add })
        {
            var failure = await NodeAsyncAssert.ThrowsAsync<SquirixException>(write, Bound, TimeProvider.System, token);
            _ = await Assert.That(failures.Add(failure)).IsTrue();
            _ = await Assert.That(failure.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
            _ = await Assert.That(failure.Error).IsEqualTo("CommitOutcomeUnknown");
            _ = await Assert.That(failure.Detail).IsEqualTo(ServerOpContract.CommitOutcomeUnknownDetail);
        }

        _ = await Assert.That(state.Read(token)).IsNull();
        _ = await Assert.That(state.Executor.HeldKeyCount).IsEqualTo(0);
    }

    /// <summary>Remove cancelled submissions before deciding presence, then inherit the exact metadata.</summary>
    /// <param name="cancelFirst">Cancel the leading set as well as the middle set.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task MixedHistory(bool cancelFirst, CancellationToken token)
    {
        var clock = JournalReplayKit.CreateWriteClock(TimeSpan.Zero, 7);
        using var ledger = CreateLedger(Dir);
        using var device = new StallableJournalSegmentWriter();
        await using var journal = await OpenAsync(Dir, ledger, device, token);
        var state = new Fixture(journal, clock);
        using var cancel = new CancellationTokenSource();
        var pause = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = state.HoldAsync(pause, token);
        var first = state.SetAsync("one", cancelFirst ? cancel.Token : token);
        var middle = state.SetAsync("cancelled", cancel.Token);
        var add = state.AddAsync("two", token);
        var ttl = TimeSpan.FromHours(3) + TimeSpan.FromTicks(9);
        var touch = state.Cache.TouchAsync(string.Empty, Key, ttl, token).AsTask();
        var update = state.Cache.UpdateAsync(string.Empty, Key, "final", token).AsTask();
        await cancel.CancelAsync();
        pause.SetResult(true);
        _ = await held;
        if (cancelFirst)
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(first, Bound, TimeProvider.System, token);
        else
            await first.WaitAsync(Bound, TimeProvider.System, token);
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(middle, Bound, TimeProvider.System, token);
        _ = await Assert.That(await add.WaitAsync(token)).IsEqualTo(cancelFirst);
        _ = await Assert.That(await touch.WaitAsync(token)).IsTrue();
        _ = await Assert.That(await update.WaitAsync(token)).IsTrue();
        await journal.StopAsync();
        var kit = new JournalReplayKit(Dir, true);
        _ = await Assert.That(kit.CountJournalRecords(token)).IsEqualTo(1);
        var recovered = await kit.RecoverAsync(clock, token);
        foreach (var entry in new[] { state.Read(token), recovered.GetEntry(Key, token) })
        {
            _ = await Assert.That(entry?.Value).IsEqualTo("final");
            _ = await Assert.That(entry?.Version).IsEqualTo(cancelFirst ? 2L : 1L);
            _ = await Assert.That(entry?.Tags?["source"]).IsEqualTo(cancelFirst ? "two" : "one");
            _ = await Assert.That(entry?.ExpiresUtc).IsEqualTo(clock.GetUtcNow().UtcDateTime.Add(ttl));
        }
    }

    /// <summary>The conditional decision reads the clock after membership freezes, before the WAL append.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CancellationDuringProjection(CancellationToken token)
    {
        using var ledger = CreateLedger(Dir);
        using var device = new StallableJournalSegmentWriter();
        await using var journal = await OpenAsync(Dir, ledger, device, token);
        using var cancel = new CancellationTokenSource();
        var clock = new DecisionClock();
        var state = new Fixture(journal, clock);
        var pause = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = state.HoldAsync(pause, token);
        var before = journal.NextSequence;
        var set = state.SetAsync("one", cancel.Token);
        var add = state.AddAsync("two", token);
        var observed = ulong.MaxValue;
        clock.OnRead = () => observed = journal.NextSequence;
        clock.OnRead += cancel.Cancel;
        pause.SetResult(true);
        _ = await held;
        await set.WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(await add.WaitAsync(Bound, TimeProvider.System, token)).IsFalse();
        _ = await Assert.That(observed).IsEqualTo(before);
        _ = await Assert.That(cancel.IsCancellationRequested).IsTrue();
        _ = await Assert.That(state.Read(token)?.Value).IsEqualTo("one");
    }

    /// <summary>Compare the same history with scalar execution, including deletes and expiration changes.</summary>
    /// <param name="seed">History seed.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(1889)]
    [Arguments(2020)]
    public async Task MatchesScalarHistory(int seed, CancellationToken token)
    {
        var clock = JournalReplayKit.CreateWriteClock(TimeSpan.Zero, 37);
        using var ledger = CreateLedger(Dir);
        using var device = new StallableJournalSegmentWriter();
        await using var journal = await OpenAsync(Dir, ledger, device, token);
        var directory = Directory.CreateDirectory(Path.Join(Dir, "scalar")).FullName;
        using var scalarLedger = CreateLedger(directory);
        using var scalarDevice = new StallableJournalSegmentWriter();
        await using var control = await OpenAsync(directory, scalarLedger, scalarDevice, token);
        var state = new Fixture(journal, clock);
        var scalar = new Fixture(control, clock, false);
        var expected = new bool[100];
        var pending = new Task<bool>[expected.Length];
        var history = new int[expected.Length];
        for (var i = 0; i < expected.Length; i++)
        {
            var step = (seed * (i + 1)) % 103;
            history[i] = step % 6;
            expected[i] = await scalar.StepAsync(history[i], i, token);
        }

        var pause = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = state.HoldAsync(pause, token);
        for (var i = 0; i < pending.Length; i++)
            pending[i] = state.StepAsync(history[i], i, token);
        pause.SetResult(true);
        _ = await held;
        var results = await Task.WhenAll(pending).WaitAsync(Bound, TimeProvider.System, token);
        for (var i = 0; i < expected.Length; i++)
            _ = await Assert.That(results[i]).IsEqualTo(expected[i]);
        await journal.StopAsync();
        var kit = new JournalReplayKit(Dir, true);
        _ = await Assert.That(kit.CountJournalRecords(token)).IsEqualTo(1);
        var replay = await kit.RecoverAsync(clock, token);
        var reference = scalar.Read(token);
        foreach (var entry in new[] { state.Read(token), replay.GetEntry(Key, token) })
        {
            _ = await Assert.That(entry?.Value).IsEqualTo(reference?.Value);
            _ = await Assert.That(entry?.Version).IsEqualTo(reference?.Version);
            _ = await Assert.That(entry?.Tags?["source"]).IsEqualTo(reference?.Tags?["source"]);
            _ = await Assert.That(entry?.ExpiresUtc).IsEqualTo(reference?.ExpiresUtc);
        }
    }

    /// <summary>Durability alone cannot release callers. An expired replacement must suppress the old value after replay.</summary>
    /// <param name="offset">Deadline offset in ticks.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(-1)]
    [Arguments(0)]
    [Arguments(1)]
    public async Task ExpiredBeforeApply(int offset, CancellationToken token)
    {
        using var ledger = CreateLedger(Dir);
        using var device = new StallableJournalSegmentWriter();
        await using var journal = await OpenAsync(Dir, ledger, device, token);
        var clock = JournalReplayKit.CreateWriteClock(TimeSpan.Zero);
        var state = new Fixture(journal, clock);
        await state.SetAsync("old", token);
        var pause = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = state.HoldAsync(pause, token);
        var ttl = TimeSpan.FromMilliseconds(1) + TimeSpan.FromTicks(offset);
        var entry = new NodeCacheEntry<string>("new", 4, clock.GetUtcNow().UtcDateTime.Add(ttl));
        var set = state.Cache.SetEntryAsync(string.Empty, Key, entry, token).AsTask();
        var add = state.AddAsync("loser", token);
        device.Flush.Arm();
        pause.SetResult(true);
        _ = await held;
        try
        {
            await device.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);

            // The writer signals a durable block before waking its apply continuation.
            journal.OnAppended += (_, _) => clock.Advance(ttl);
            _ = await Assert.That(state.Read(token)?.Value).IsEqualTo("old");
            _ = await Assert.That(set.IsCompleted).IsFalse();
            _ = await Assert.That(add.IsCompleted).IsFalse();
        }
        finally
        {
            device.ReleaseAll();
        }

        await set.WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(await add.WaitAsync(Bound, TimeProvider.System, token)).IsFalse();
        _ = await Assert.That(state.Read(token)).IsNull();
        await journal.StopAsync();
        var kit = new JournalReplayKit(Dir, true);
        var recovered = await kit.RecoverAsync(clock, token);
        _ = await Assert.That(recovered.GetEntry(Key, token)).IsNull();
        _ = await Assert.That(kit.CountJournalRecords(token)).IsEqualTo(2);
    }

    /// <summary>The keyed executor publishes a single effect for a group and holds all outcomes through shared sync.</summary>
    /// <param name="fail">Fail the sync before any apply.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The fixture did not supply the Acorin engine.</exception>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WalDependentResult(bool fail, CancellationToken token)
    {
        using var ledger = CreateLedger(Dir);
        using var device = new StallableJournalSegmentWriter();
        await using var journal = await OpenAsync(Dir, ledger, device, token);
        var cache = TestCache.Create<string>(TimeProvider.System);
        if (cache is not AcorinCacheAdapter<string> physical)
            throw new InvalidOperationException("Expected Acorin.");

        var window = new WalApplyWindow(8, 0);
        var queue = new WalReadyQueue(physical.MutationGroupCount, 2, 65536, 65536, 8192, TimeProvider.System, window);
        var state = new Fixture(journal, TimeProvider.System, physical: physical, route: new WalMutationRoute(queue, physical.MutationGroupIndex));
        var path = Path.Join(Dir, "isolated.wal");
        using var file = new StallableJournalSegmentWriter();
        using var owner = new WalGroupWriter(queue, file, _ => path, new WalFlushWindow(8, 512));
        await using var writer = ThreadRace.Start((owner, queue), static s => s.owner.Run(), static s => s.queue.Close(), token);
        var pause = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = state.HoldAsync(pause, token);
        using var cancel = CancellationTokenSource.CreateLinkedTokenSource(token);
        var set = state.SetAsync("one", cancel.Token);
        var add = state.AddAsync("two", token);
        file.Flush.Arm();
        pause.SetResult(true);
        _ = await held;
        try
        {
            await file.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            await cancel.CancelAsync();
            _ = await Assert.That(set.IsCompleted).IsFalse();
            _ = await Assert.That(add.IsCompleted).IsFalse();
            _ = await Assert.That(state.Read(token)).IsNull();
            if (fail)
                file.Flush.ReleaseWithFailure(new IOException("shared sync failed"));
        }
        finally
        {
            file.Flush.Release();
        }

        await CheckWalResultAsync(set, add, fail, token);
        queue.Close();
        await writer.Completion.WaitAsync(Bound, TimeProvider.System, token);
        _ = await Assert.That(window.Through).IsEqualTo(fail ? 0UL : 1UL);
        _ = await Assert.That(owner.WrittenThrough).IsEqualTo(1UL);
        _ = await Assert.That(state.Read(token)?.Value).IsEqualTo(fail ? null : "one");
        _ = await Assert.That(state.Executor.HeldKeyCount).IsEqualTo(0);
        _ = await Assert.That(window.Available).IsEqualTo(8);
    }

    /// <summary>Stop releases a dependent group while the writer keeps its stalled and queued blocks for retry.</summary>
    /// <param name="fail">Fail the pending sync after the stop budget expires.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The fixture did not supply the Acorin engine.</exception>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task WalStopTimeout(bool fail, CancellationToken token)
    {
        var options = new PersistenceOptions { DataDir = Dir };
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var recovery = WalRecovery.Prepare(Dir, new State(), [], token);
        using var file = new StallableJournalSegmentWriter();
        if (TestCache.Create<string>(TimeProvider.System) is not AcorinCacheAdapter<string> physical)
            throw new InvalidOperationException("Expected Acorin.");

        await using var journal = new WalCoordinator(
            options,
            ledger,
            (recovery, new AsyncManualResetEvent(true)),
            physical.MutationGroupCount,
            NullLoggerFactory.Instance,
            TimeProvider.System,
            file);
        var queue = journal.ReadyQueue;
        var state = new Fixture(journal, TimeProvider.System, physical: physical, route: new WalMutationRoute(queue, physical.MutationGroupIndex));
        await state.SetAsync("before", token);
        var pause = new TaskCompletionSource<bool>(TaskCreationOptions.RunContinuationsAsynchronously);
        var held = state.HoldAsync(pause, token);
        var set = state.SetAsync("after", token);
        var add = state.AddAsync("dependent", token);
        file.Flush.Arm();
        pause.SetResult(true);
        _ = await held;
        try
        {
            await file.Flush.Entered.WaitAsync(Bound, TimeProvider.System, token);
            await CheckTimeoutAsync(journal, token);
            await CheckWalResultAsync(set, add, true, token);
            _ = await Assert.That(state.Executor.HeldKeyCount).IsEqualTo(0);
            _ = await Assert.That(file.DisposeCount).IsEqualTo(0);
            _ = await Assert.That(queue.MemoryBytes).IsGreaterThan(0L);
            if (fail)
                file.Flush.ReleaseWithFailure(new IOException("late sync failure"));
        }
        finally
        {
            file.Flush.Release();
        }

        await CheckDrainAsync(journal, fail, token);
        _ = await Assert.That(file.DisposeCount).IsEqualTo(1);
        _ = await Assert.That(state.Read(token)?.Value).IsEqualTo("before");
        _ = await Assert.That(queue.MemoryBytes).IsEqualTo(0L);
        _ = await Assert.That(queue.ApplyWindow!.Through).IsEqualTo(1UL);
        _ = await Assert.That(queue.ApplyWindow.Gate.Pending).IsEqualTo(0);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(fail ? 2UL : 5UL);

        // The injected failure leaves the complete block on disk but prevents writing the queued suffix.
        _ = await Assert.That(WalRecovery.Prepare(Dir, new State(), [], token).NextSequence).IsEqualTo(fail ? 3UL : 5UL);
    }

    private static Ledger CreateLedger(string directory) => new(Options(directory), NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);

    private static PersistenceOptions Options(string directory) => new()
    {
        DataDir = directory,
        JournalGroupCommitMaxWait = TimeSpan.FromMilliseconds(20),
        JournalGroupCommitMaxBatch = 1,
    };

    private static Task<WalCoordinator> OpenAsync(string directory, Ledger ledger, StallableJournalSegmentWriter writer, CancellationToken token) =>
        WalTestJournal.OpenDeviceAsync(Options(directory), ledger, writer, NullLoggerFactory.Instance, TimeProvider.System, token);

    private static async Task CheckDrainAsync(WalCoordinator journal, bool fail, CancellationToken token)
    {
        if (!fail)
        {
            await journal.StopAsync();
            return;
        }

        var error = await NodeAsyncAssert.ThrowsAsync<IOException>(journal.StopAsync().AsTask(), Bound, TimeProvider.System, token);
        _ = await Assert.That(error.Message).IsEqualTo("late sync failure");
        _ = await Assert.That(journal.GetJournalThreadFailure()).IsSameReferenceAs(error);
    }

    private static async Task CheckTimeoutAsync(WalCoordinator journal, CancellationToken token)
    {
        var pending = await journal.ReadyQueue.TakeAsync(0, 64, token);
        pending.Publish([new JournalRecord { Key = CacheKey.Default("queued"), Operation = JournalOperationKind.Remove }]);
        var late = await journal.ReadyQueue.TakeAsync(0, 64, token);
        var fence = journal.AwaitDurabilityCommitAsync(token);
        var stop = StopImmediatelyAsync(journal);
        _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(stop, Bound, TimeProvider.System, token);
        late.Publish([new JournalRecord { Key = CacheKey.Default("late"), Operation = JournalOperationKind.Remove }]);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(fence.AsTask(), Bound, TimeProvider.System, token);
        foreach (var item in new[] { pending, late })
            _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(item.Completion.AsTask(), Bound, TimeProvider.System, token);
    }

    private static Task StopImmediatelyAsync(WalCoordinator journal) => journal.StopAsync(TimeSpan.Zero).AsTask();

    private static async Task CheckWalResultAsync(Task set, Task<bool> add, bool fail, CancellationToken token)
    {
        if (fail)
        {
            foreach (var task in new Task[] { set, add })
            {
                var error = await NodeAsyncAssert.ThrowsAsync<SquirixException>(task, Bound, TimeProvider.System, token);
                _ = await Assert.That(error.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
            }
        }
        else
        {
            await set.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(await add.WaitAsync(Bound, TimeProvider.System, token)).IsFalse();
        }
    }

    private sealed class DecisionClock : TimeProvider
    {
        internal Action? OnRead { get; set; }

        public override DateTimeOffset GetUtcNow()
        {
            var pending = OnRead;
            OnRead = null;
            pending?.Invoke();
            return TimeProvider.System.GetUtcNow();
        }
    }

    private sealed class Fixture
    {
        private readonly ICacheOwner<string> _physical;

        internal Fixture(IJournalCoordinator journal, TimeProvider clock, bool combine = true, ICacheOwner<string>? physical = null, WalMutationRoute? route = null)
        {
            _physical = physical ?? TestCache.Create<string>(clock);
            Executor = new DurableMutationExecutor(journal, NullLogger<DurableMutationExecutor>.Instance) { Wal = route ?? new WalMutationRoute(journal.ReadyQueue!, static _ => 0) };
            Cache = new JournalLoggingCacheDecorator<string>(new RequestCacheAdapter<string>(_physical), Executor, clock, _physical.RawReader, Key.Namespace)
            {
                CombineLocalWrites = combine,
            };
        }

        internal JournalLoggingCacheDecorator<string> Cache { get; }

        internal DurableMutationExecutor Executor { get; }

        internal Task<bool> AddAsync(string value, CancellationToken token) => Cache.TryAddEntryAsync(string.Empty, Key, Entry(value, 2), token).AsTask();

        internal ValueTask<bool> HoldAsync(TaskCompletionSource<bool> pause, CancellationToken token) =>
            Executor.ReadUnderMutationLockAsync(Key, pause, static (source, _, ct) => new ValueTask<bool>(source.Task.WaitAsync(ct)), token);

        internal NodeCacheEntry<string>? Read(CancellationToken token) => _physical.GetEntry(Key, token);

        internal Task SetAsync(string value, CancellationToken token) => Cache.SetEntryAsync(string.Empty, Key, Entry(value, 1), token).AsTask();

        internal async Task<bool> StepAsync(int operation, int index, CancellationToken token)
        {
            var value = index.ToString(System.Globalization.CultureInfo.InvariantCulture);
            if (operation == 0)
            {
                await SetAsync(value, token);
                return true;
            }

            return operation switch
            {
                1 => await AddAsync(value, token),
                2 => await Cache.TouchAsync(string.Empty, Key, TimeSpan.FromHours(1) + TimeSpan.FromTicks(index), token),
                3 => await Cache.RemoveExpirationAsync(string.Empty, Key, token),
                4 => await Cache.UpdateAsync(string.Empty, Key, value, token),
                _ => await Cache.RemoveAsync(string.Empty, Key, token),
            };
        }

        private static NodeCacheEntry<string> Entry(string value, long version) =>
            new(value, version, tags: new Dictionary<string, string>(StringComparer.Ordinal) { ["source"] = value }.ToFrozenDictionary(StringComparer.Ordinal));
    }

    private sealed class WriteTrace : IJournalOperationTracer
    {
        public bool IsEnabled => true;

        internal bool Failed { get; private set; }

        internal int Finished { get; private set; }

        internal int Started { get; private set; }

        public IJournalOperationTraceScope? Begin(JournalOperationKind kind, in JournalOperationTraceContext? context)
        {
            if (kind != JournalOperationKind.Put)
                return null;

            Started++;
            return new Scope(this);
        }

        private sealed class Scope : IJournalOperationTraceScope
        {
            private readonly WriteTrace _owner;

            internal Scope(WriteTrace owner)
            {
                _owner = owner;
            }

            public void Dispose() => _owner.Finished++;

            public void SetError() => _owner.Failed = true;
        }
    }
}
