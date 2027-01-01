using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Logging;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Manifest;

/// <summary>Order of <see cref="Ledger.Dispose" /> between manifest retention and the manifest publisher.</summary>
[Immutable]
public sealed class LedgerDisposeTests : IsolatedStorageTestBase
{
    private const int ManifestPublisherLeakedEventId = 1019;

    /// <summary>Retention is stopped before the publisher drains, so a roll committed during disposal cannot schedule a cleanup.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeStopsRetentionBeforeDrain(CancellationToken cancellationToken)
    {
        var ledger = new Ledger(StoreTestSupport.CreateOptions(Dir), NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await ledger.WriteAsync(new State { CurrentJournal = 1 }, cancellationToken);
        using var probe = new DrainProbe(ledger, cancellationToken);
        ledger.EnqueueRoll(2, 2, probe.HoldFirstRoll, static _ => { });
        ledger.EnqueueRoll(3, 3, probe.RecordDrainedRoll, static _ => { });
        await probe.WaitUntilHeldAsync();

        var disposing = Task.Factory.StartNew(static state => (state as Ledger)!.Dispose(), ledger, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        try
        {
            // The publisher is held on the first roll, so a stop that only comes after the drain never happens here and the wait times out.
            await ledger.WaitUntilAsync(static l => l.IsRetentionStopped, cancellationToken);
        }
        finally
        {
            probe.Release();
            await disposing;
        }

        _ = await Assert.That(probe.StoppedWhenDrained).IsTrue();
    }

    /// <summary>A manifest roll stuck on disk does not hang disposal: it returns within the budget, reports the leaked publisher, and refuses the roll queued behind.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StuckPublisherDoesNotHangDispose(CancellationToken cancellationToken)
    {
        var log = new EventRecordingLogger();
        var ledger = new Ledger(StoreTestSupport.CreateOptions(Dir), log, NoOpRetentionFailureMetrics.Instance, publisherStopBudget: TimeSpan.FromMilliseconds(100));
        await ledger.WriteAsync(new State { CurrentJournal = 1 }, cancellationToken);
        using var probe = new DrainProbe(ledger, cancellationToken);
        var refused = new TaskCompletionSource<Exception>(TaskCreationOptions.RunContinuationsAsynchronously);
        ledger.EnqueueRoll(2, 2, probe.HoldFirstRoll, static _ => { });
        ledger.EnqueueRoll(3, 3, static () => { }, failure => refused.TrySetResult(failure));
        await probe.WaitUntilHeldAsync();

        var disposing = Task.Factory.StartNew(static state => (state as Ledger)!.Dispose(), ledger, CancellationToken.None, TaskCreationOptions.LongRunning, TaskScheduler.Default);
        try
        {
            await disposing.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, cancellationToken);
        }
        finally
        {
            probe.Release();
        }

        _ = await Assert.That(log.Find(ManifestPublisherLeakedEventId)?.Level).IsEqualTo(ServerLogLevel.Error);
        _ = await Assert.That(await refused.Task.WaitAsync(cancellationToken)).IsTypeOf<ObjectDisposedException>();
    }

    /// <summary>Holds the publisher on the first roll and records whether retention was stopped when the roll behind it was committed.</summary>
    private sealed class DrainProbe : IDisposable
    {
        private readonly CancellationToken _cancellationToken;
        private readonly TaskCompletionSource _held = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly Ledger _ledger;
        private readonly ManualResetEventSlim _release = new();
        private int _stoppedWhenDrained;

        internal DrainProbe(Ledger ledger, CancellationToken cancellationToken)
        {
            _ledger = ledger;
            _cancellationToken = cancellationToken;
        }

        internal bool StoppedWhenDrained => Volatile.Read(ref _stoppedWhenDrained) != 0;

        public void Dispose() => _release.Dispose();

        internal void HoldFirstRoll()
        {
            _ = _held.TrySetResult();
            _release.Wait(_cancellationToken);
        }

        internal void RecordDrainedRoll() => Volatile.Write(ref _stoppedWhenDrained, _ledger.IsRetentionStopped ? 1 : 0);

        internal void Release() => _release.Set();

        internal Task WaitUntilHeldAsync() => _held.Task.WaitAsync(_cancellationToken);
    }
}
