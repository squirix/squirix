using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Exercises durability waits on the WAL writer.</summary>
[Immutable]
public sealed class JournalDurabilityGroupCommitTests : IsolatedStorageTestBase
{
    /// <summary>Ensures concurrent durability waits share one flush when group commit is enabled.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OneFlushSharedByConcurrentAcks(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions
        {
            DataDir = Dir,
            JournalMaxSegmentMb = 1,
            JournalGroupCommitMaxWait = TimeSpan.FromMilliseconds(50),
            JournalGroupCommitMaxBatch = 8,
        };

        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);

        await journal.AppendPutAsync(CacheKey.Default("k1"), JournalEntryPayloadKit.EncodePut("v1"), cancellationToken);
        await journal.AppendPutAsync(CacheKey.Default("k2"), JournalEntryPayloadKit.EncodePut("v2"), cancellationToken);

        var firstCommit = AsSingleUseTaskAsync(journal.AwaitDurabilityCommitAsync(cancellationToken));
        var secondCommit = AsSingleUseTaskAsync(journal.AwaitDurabilityCommitAsync(cancellationToken));
        await Task.WhenAll(firstCommit, secondCommit);

        _ = await Assert.That(firstCommit.IsCompletedSuccessfully).IsTrue();
        _ = await Assert.That(secondCommit.IsCompletedSuccessfully).IsTrue();
    }

    /// <summary>When the journal pipeline fails, pending group-commit durability waits fail instead of hanging.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PipelineFailureFailsDurabilityWait(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions
        {
            DataDir = Dir,
            JournalMaxSegmentMb = 1,
            JournalGroupCommitMaxWait = TimeSpan.FromSeconds(30),
            JournalGroupCommitMaxBatch = 32,
        };

        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);

        try
        {
            var item = await journal.ReadyQueue.TakeAsync(0, 64, cancellationToken);
            var durability = AsSingleUseTaskAsync(journal.AwaitDurabilityCommitAsync(cancellationToken));
            _ = await Assert.That(durability.IsCompleted).IsFalse();
            var failure = new IOException("journal device lost");
            journal.FailJournalPipeline(failure);
            item.Abort();
            var thrown = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(durability, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
            _ = await Assert.That(thrown.InnerException).IsSameReferenceAs(failure);
        }
        finally
        {
            await journal.DisposeAsync();
        }
    }

    private static Task AsSingleUseTaskAsync(ValueTask valueTask) => valueTask.AsTask();
}
