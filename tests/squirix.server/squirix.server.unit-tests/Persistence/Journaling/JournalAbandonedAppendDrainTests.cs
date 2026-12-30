using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>
/// Abandoned ring items: when the journal thread can no longer complete admitted
/// appends, their uncancellable acks must fail and the queued-appends counter must return to
/// baseline instead of hanging and leaking.
/// </summary>
[Immutable]
public sealed class JournalAbandonedAppendDrainTests : IsolatedStorageTestBase
{
    private const int FillPayloadSize = 8_192;
    private const int LargePayloadSize = 16_000;
    private const int PendingAppends = 4;

    /// <summary>
    /// A failed segment roll fails the pipeline: durable appends parked behind the
    /// roll-deferred frame fault instead of hanging, and the counter returns to baseline.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedRollFailsPendingDurableAppends(CancellationToken cancellationToken)
    {
        var options = CreateOptions(Dir);
        using var ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, ledger, TimeProvider.System, cancellationToken);
        await journal.WaitForStartupAsync(cancellationToken);
        var pipelined = (await Assert.That(journal).IsTypeOf<WalCoordinator>())!;

        var payload = JournalEntryPayloadKit.EncodePut("v");
        await journal.AppendPutDurablyUnderGateAsync(CacheKey.Default("seed"), payload, cancellationToken);
        var baseline = pipelined.ReadyQueue.Outstanding;

        var overflowPayload = new byte[LargePayloadSize];
        Array.Fill(overflowPayload, Convert.ToByte('y'));
        var overflowKey = CacheKey.Default("overflow-key");
        await FillSegmentOneForOverflowAsync(pipelined, FrameLength(overflowPayload, overflowKey), cancellationToken);

        // A disposed ledger refuses every queued roll, so the journal-triggered roll fails.
        ledger.Dispose();

        var overflow = journal.AppendPutUnderGateAsync(overflowKey, overflowPayload, cancellationToken).AsTask();
        var pending = StartDurableAppends(journal, payload, AppendDurableAsync, cancellationToken);
        pending.Add(overflow);

        await pipelined.WaitUntilAsync(static j => j.GetJournalThreadFailure() != null, TimeSpan.FromSeconds(15), TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.GetJournalThreadFailure()).IsNotNull();

        var all = Task.WhenAll(pending);
        await all.WaitUntilAsync(static t => t.IsCompleted, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(all.IsFaulted).IsTrue().Because("Append tasks completed instead of faulting.");
        _ = all.Exception;

        // Task.WhenAll faults when any constituent faults: assert every append faulted, not just one.
        for (var i = 0; i < pending.Count; i++)
        {
            _ = await Assert.That(pending[i].IsFaulted).IsTrue().Because("Append task completed instead of faulting.");
            _ = pending[i].Exception;
        }

        _ = await Assert.That(pipelined.ReadyQueue.Outstanding).IsEqualTo(baseline);
    }

    private static Task AppendDurableAsync(IJournalCoordinator journal, CacheKey key, byte[] payload, CancellationToken cancellationToken) =>
        journal.AppendPutUnderGateAsync(key, payload, cancellationToken).AsTask();

    private static PersistenceOptions CreateOptions(string dataDir) => new()
    {
        DataDir = dataDir,
        JournalMaxSegmentMb = 1,
    };

    private static async Task FillSegmentOneForOverflowAsync(WalCoordinator journal, int overflowFrameLen, CancellationToken cancellationToken)
    {
        var fillPayload = new byte[FillPayloadSize];
        Array.Fill(fillPayload, Convert.ToByte('x'));
        var fillKey = CacheKey.Default("fill");
        var fillFrameLen = FrameLength(fillPayload, fillKey);
        const long maxBytes = 1024L * 1024L;

        for (var i = 0; i < 16_384 && journal.CurrentSegmentIndex == 1; i++)
        {
            if (journal.UsedBytes + overflowFrameLen > maxBytes)
                break;

            if (journal.UsedBytes + fillFrameLen > maxBytes)
                break;

            await journal.AppendPutUnderGateAsync(fillKey, fillPayload, cancellationToken);
            await journal.AwaitDurabilityCommitAsync(cancellationToken);
        }

        _ = await Assert.That(journal.CurrentSegmentIndex).IsEqualTo(1);
        _ = await Assert.That(journal.UsedBytes + overflowFrameLen > maxBytes).IsTrue();
    }

    private static int FrameLength(ReadOnlyMemory<byte> payload, CacheKey key)
    {
        var record = new JournalRecord
        {
            Sequence = 1,
            UnixMs = 1,
            Operation = JournalOperationKind.Put,
            Key = key,
            PutEntryBytes = payload,
        };
        return PreparedWalBlock.Prepare([record]).TotalLength;
    }

    private static List<Task> StartDurableAppends<TTarget>(
        TTarget target,
        byte[] payload,
        Func<TTarget, CacheKey, byte[], CancellationToken, Task> append,
        CancellationToken cancellationToken)
    {
        var pending = new List<Task>(PendingAppends);
        for (var i = 0; i < PendingAppends; i++)
            pending.Add(append(target, CacheKey.Default("pending-" + NodeInvariantIndexStrings.Format(i)), payload, cancellationToken));

        return pending;
    }
}
