using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>
/// A graceful stop seals the group commit after the final flush at shutdown: waiters whose frames that flush covered
/// succeed, while a failure recorded earlier or a failed final flush keeps the commit outcome unknown.
/// </summary>
[Immutable]
public sealed class JournalGroupCommitSealTests : IsolatedStorageTestBase
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    private static readonly byte[] Payload = [1, 2, 3];

    /// <summary>A failure recorded before the stop keeps parked and later waits failing, and the seal does not override it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task EarlierFailureStaysUnknown(CancellationToken cancellationToken)
    {
        var options = CreateOptions();
        var groupCommit = new JournalDurabilityGroupCommit(static () => { }, static () => { }, static _ => { }, options, TimeProvider.System);
        var parked = groupCommit.AwaitCommitAsync(CancellationToken.None).AsTask();
        var failure = new IOException("pipeline failed");

        _ = await Assert.That(groupCommit.CancelPending(failure)).IsEqualTo(0);
        _ = await Assert.That(groupCommit.SealAfterFinalFlush()).IsEqualTo(0);

        _ = await Assert.That(await NodeAsyncAssert.ThrowsAsync<IOException>(parked, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken)).IsSameReferenceAs(failure);
        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(groupCommit.AwaitCommitAsync(CancellationToken.None), TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
    }

    /// <summary>A failed final flush at shutdown leaves the parked waiter faulted, never completed.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedFinalFlushStaysUnknown(CancellationToken cancellationToken)
    {
        var options = CreateOptions();
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        using var writer = new FlushSegmentWriter(new IOException("simulated fsync failure")) { InitialLength = WalBlockHeader.Segment.Length };
        await using var journal = await WalTestJournal.OpenDeviceAsync(options, manifestStore, writer, NullLoggerFactory.Instance, TimeProvider.System, cancellationToken);
        var parked = journal.AppendPutUnderGateAsync(new CacheKey("ns", "k"), Payload, cancellationToken).AsTask();

        var error = await NodeAsyncAssert.ThrowsAsync<IOException>(journal.StopAsync(), Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.GetJournalThreadFailure()).IsSameReferenceAs(error);

        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(parked, Bound, TimeProvider.System, cancellationToken);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(journal.AwaitDurabilityCommitAsync(cancellationToken), Bound, TimeProvider.System, cancellationToken);
    }

    /// <summary>A waiter parked in an open batch at graceful stop completes successfully and advances the durable prefix.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task StopCompletesParkedWaiter(CancellationToken cancellationToken)
    {
        var options = CreateOptions();
        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        using var writer = new FlushSegmentWriter { InitialLength = WalBlockHeader.Segment.Length };
        await using var journal = await WalTestJournal.OpenDeviceAsync(options, manifestStore, writer, NullLoggerFactory.Instance, TimeProvider.System, cancellationToken);
        var parked = journal.AppendPutUnderGateAsync(new CacheKey("ns", "k"), Payload, cancellationToken).AsTask();
        _ = await Assert.That(parked.IsCompleted).IsFalse();

        await journal.StopAsync();

        await parked.WaitAsync(Bound, TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.NextSequence).IsEqualTo(2UL);
        _ = await Assert.That(journal.GetJournalThreadFailure()).IsNull();
    }

    private PersistenceOptions CreateOptions() => new()
    {
        DataDir = Dir,
        JournalMaxSegmentMb = 4,
        JournalGroupCommitMaxWait = TimeSpan.FromHours(1),
        JournalGroupCommitMaxBatch = 64,
    };
}
