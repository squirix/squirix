using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>
/// Racing appends against disposal must settle explicitly: every published frame is flushed by
/// disposal (durable) or its append fails with <see cref="ObjectDisposedException" />. Nothing
/// may hang, and no acknowledged frame may be missing from the journal. The durability wait past
/// publication is best effort: shutdown may fail it routinely without un-counting the frame.
/// </summary>
[Immutable]
public sealed class JournalShutdownQuiescenceTests : IsolatedStorageTestBase
{
    /// <summary>
    /// Appends issued after disposal fail explicitly instead of hanging or vanishing: the stopped WAL refuses them with the
    /// <see cref="ObjectDisposedException" /> as the cause, and the durability wait throws it directly.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AppendAfterDisposeReportsDisposalCause(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions
        {
            DataDir = Dir,
            JournalMaxSegmentMb = 4,
        };

        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        await journal.WaitForStartupAsync(cancellationToken);

        // ReSharper disable once DisposeOnUsingVariable
        await journal.DisposeAsync();

        var payload = JournalEntryPayloadKit.EncodePut("v");
        var rejected = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            journal.AppendPutAsync(CacheKey.Default("late"), payload, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(rejected.InnerException).IsTypeOf<ObjectDisposedException>();
        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(
            journal.AwaitDurabilityCommitAsync(cancellationToken), TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
    }

    /// <summary>Cancelling a fence before admission must not hold an apply slot.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task CanceledFenceLeavesNoApplySlot(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions
        {
            DataDir = Dir,
            JournalMaxSegmentMb = 4,
        };

        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        await journal.WaitForStartupAsync(cancellationToken);

        using var cts = new CancellationTokenSource();
        await cts.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(
            journal.AwaitDurabilityCommitAsync(cts.Token),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(journal.InFlightApplyGate.Pending).IsEqualTo(0);
    }

    /// <summary>Zero budget reports a live producer. A second stop joins after that producer exits.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StopPendingProducer(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions { DataDir = Dir };
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, ledger, TimeProvider.System, cancellationToken);
        var item = await journal.ReadyQueue.TakeAsync(0, 64, cancellationToken);
        try
        {
            _ = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(
                journal.StopAsync(TimeSpan.Zero), TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
            _ = await Assert.That(journal.ReadyQueue.Drained).IsFalse();
        }
        finally
        {
            item.Abort();
        }

        await journal.StopAsync();
        _ = await Assert.That(journal.ReadyQueue.Drained).IsTrue();
    }

    /// <summary>Appends racing disposal on the group-commit path settle explicitly without loss.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public Task ShutdownRaceSettlesAppendsGroupCommit(CancellationToken cancellationToken) => RaceAppendsAgainstShutdownAsync(Dir, TimeSpan.FromMilliseconds(2), cancellationToken);

    /// <summary>Appends racing disposal on the strict fsync path settle explicitly without loss.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public Task ShutdownRaceSettlesAppendsStrict(CancellationToken cancellationToken) => RaceAppendsAgainstShutdownAsync(Dir, TimeSpan.Zero, cancellationToken);

    private static async Task AppendLoopAsync(IJournalCoordinator journal, byte[] payload, int writer, int ops, HashSet<string> successes, Lock gate)
    {
        for (var i = 0; i < ops; i++)
        {
            var key = $"q{writer}-{i}";
            try
            {
                await journal.AppendPutAsync(CacheKey.Default(key), payload, CancellationToken.None);
            }
            catch (ObjectDisposedException)
            {
                return;
            }
            catch (InvalidOperationException ex) when (ex.InnerException is ObjectDisposedException)
            {
                return;
            }

            lock (gate)
                _ = successes.Add(key);
        }
    }

    private static async Task RaceAppendsAgainstShutdownAsync(string dataDir, TimeSpan groupCommitMaxWait, CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions
        {
            DataDir = dataDir,
            JournalMaxSegmentMb = 4,
            JournalGroupCommitMaxWait = groupCommitMaxWait,
            JournalGroupCommitMaxBatch = 8,
        };

        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        await journal.WaitForStartupAsync(cancellationToken);

        const int writers = 8;
        const int opsPerWriter = 50;
        var payload = JournalEntryPayloadKit.EncodePut("v");
        var successes = new HashSet<string>(StringComparer.Ordinal);
        var gate = new Lock();
        var traffic = StartAppendTrafficAsync(journal, payload, writers, opsPerWriter, successes, gate);

        // Stop after the first durable append while producers are still racing admission.
        await journal.WaitUntilAsync(static j => j.AppendedOps > 0, TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken).ConfigureAwait(false);

        _ = await Assert.That(journal.AppendedOps > 0).IsTrue();

        // ReSharper disable once DisposeOnUsingVariable
        await journal.DisposeAsync();

        // Any hang here fails the test via timeout: no waiter may park forever.
        await traffic.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        var found = new HashSet<string>(StringComparer.Ordinal);
        using var records = WalTestJournal.Replay(dataDir, cancellationToken).GetEnumerator();
        while (records.MoveNext())
        {
            if (records.Current.Operation == JournalOperationKind.Put)
                _ = found.Add(records.Current.Key.Key);
        }

        foreach (var key in successes)
            _ = await Assert.That(found.Contains(key)).IsTrue().Because($"acknowledged append '{key}' is missing from the journal.");

        // Self-check, not luck: polling above guarantees at least one admitted append, and an
        // admitted append always completes (or trips the hang guard), so zero successes would mean
        // the shutdown overlap never happened rather than a passing test.
        _ = await Assert.That(successes.Count > 0).IsTrue().Because("the race admitted no appends; the shutdown overlap was not exercised.");
    }

    private static Task StartAppendTrafficAsync(IJournalCoordinator journal, byte[] payload, int writers, int opsPerWriter, HashSet<string> successes, Lock gate)
    {
        var tasks = new Task[writers];
        for (var w = 0; w < writers; w++)
            tasks[w] = AppendLoopAsync(journal, payload, w, opsPerWriter, successes, gate);

        return Task.WhenAll(tasks);
    }
}
