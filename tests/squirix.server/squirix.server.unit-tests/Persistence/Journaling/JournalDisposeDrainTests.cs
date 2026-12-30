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
/// Disposing the coordinator must drain every append already enqueued to the journal ring before
/// the journal thread stops, so an abrupt shutdown never silently drops acknowledged mutations.
/// </summary>
[Immutable]
public sealed class JournalDisposeDrainTests : IsolatedStorageTestBase
{
    /// <summary>Appends enqueued right before disposal are all present in the journal after reopen.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposePersistsEnqueuedAppends(CancellationToken cancellationToken)
    {
        var options = new PersistenceOptions
        {
            DataDir = Dir,
            JournalMaxSegmentMb = 4,
        };

        using var manifestStore = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        await using var journal = await WalTestJournal.OpenAsync(options, manifestStore, TimeProvider.System, cancellationToken);
        await journal.WaitForStartupAsync(cancellationToken);
        var pending = new List<Task>();
        for (var i = 0; i < 8; i++)
        {
            var key = CacheKey.Default($"drain{i}");
            var item = await journal.ReadyQueue.TakeAsync(0, 256, cancellationToken);
            item.Publish([new JournalRecord { Operation = JournalOperationKind.Put, Key = key, PutPayload = JournalEntryPayloadKit.EncodePut("v") }]);
            pending.Add(item.ApplyAsync(0, static (value, _) => ValueTask.FromResult(value)).AsTask());
        }

        await journal.DisposeAsync();
        await Task.WhenAll(pending).WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(journal.ReadyQueue.Drained).IsTrue();

        var expectedKeys = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < 8; i++)
            _ = expectedKeys.Add($"drain{i}");

        var foundKeys = new HashSet<string>(StringComparer.Ordinal);
        using var records = WalTestJournal.Replay(Dir, cancellationToken).GetEnumerator();
        while (records.MoveNext())
        {
            _ = await Assert.That(records.Current.Operation).IsEqualTo(JournalOperationKind.Put);
            _ = foundKeys.Add(records.Current.Key.Key);
        }

        _ = await Assert.That(expectedKeys.SetEquals(foundKeys)).IsTrue().Because($"expected keys: {string.Join(", ", expectedKeys)}; found keys: {string.Join(", ", foundKeys)}");
    }
}
