using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.PerformanceTests.Support;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.PerformanceTests.Node.App;

/// <summary>Checks segment write batching under contention.</summary>
[Immutable]
[Explicit]
[Category("JournalWrites")]
public sealed class DurableMutationWriteAckStallTests : IsolatedStorageTestBase
{
    private static readonly string KeyW = CacheKey.Default("w").ToString();

    private static readonly TimeSpan ShutdownBudget = TimeSpan.FromMilliseconds(250);

    private static readonly TimeSpan StallTimeout = TimeSpan.FromSeconds(10);

    /// <summary>Independent frames queued behind a stalled writer are combined into fewer file writes.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task QueuedFramesShareSegmentWrites(CancellationToken cancellationToken)
    {
        const int count = 32;
        await using var journal = await CreateWarmJournalAsync(cancellationToken);
        var executor = new DurableMutationExecutor(journal.Journal, NullLogger<DurableMutationExecutor>.Instance)
        {
            Wal = new WalMutationRoute(journal.Journal.ReadyQueue, static key => StringComparer.Ordinal.GetHashCode(key.Key) & 31),
        };
        var memory = new AppliedKeys();
        var requests = new Task<int>[count];
        var keys = new string[count];
        var expectedSequence = journal.Journal.NextSequence + count;
        var writesBefore = journal.Writer.WriteCount;
        journal.Writer.Write.Arm();
        try
        {
            for (var i = 0; i < count; i++)
            {
                var key = $"queued-{i}";
                keys[i] = CacheKey.Default(key).ToString();
                requests[i] = memory.PutAsync(executor, journal.Journal, key, cancellationToken);
                if (i == 0)
                    await journal.Writer.Write.Entered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            }

            await journal.Journal.WaitUntilAsync(static j => j.ReadyQueue.Outstanding == count, StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(expectedSequence - count);
            _ = await Assert.That(memory.Snapshot).IsEmpty();
        }
        finally
        {
            journal.Writer.Write.Release();
        }

        _ = await Task.WhenAll(requests).WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        var writeCount = journal.Writer.WriteCount - writesBefore;
        _ = await Assert.That(writeCount).IsGreaterThan(0);
        _ = await Assert.That(writeCount).IsLessThan(count / 2);
        _ = await Assert.That(memory.Snapshot).IsEqualTo(StallableJournal.Describe(keys));
        _ = await Assert.That(journal.Journal.NextSequence).IsEqualTo(expectedSequence);
        await journal.Journal.StopAsync(ShutdownBudget);
        _ = await Assert.That(await journal.RecoverAsync(cancellationToken)).IsEqualTo(StallableJournal.Describe([.. keys, KeyW]));
    }

    /// <summary>Creates a group commit journal with a short shutdown budget whose segment header and a first frame are already written.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The started journal.</returns>
    private async Task<StallableJournal> CreateWarmJournalAsync(CancellationToken cancellationToken)
    {
        var journal = new StallableJournal(Dir, cancellationToken);
        try
        {
            // The first write also writes the segment header: warm up so an armed write stall catches the frame under test.
            await journal.Journal.AppendPutUnderGateAsync(CacheKey.Default("w"), JournalEntryPayloadKit.EncodePut("w"), cancellationToken);
            return journal;
        }
        catch
        {
            await journal.DisposeAsync();
            throw;
        }
    }
}
