using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Threading;

namespace Squirix.PerformanceTests.Support;

/// <summary>Real WAL writer and manifest for the write batching workload.</summary>
[Mutable]
internal sealed class StallableJournal : IAsyncDisposable
{
    private readonly Ledger _ledger;
    private readonly PersistenceOptions _options;

    internal StallableJournal(string directory, CancellationToken token)
    {
        var options = new PersistenceOptions
        {
            DataDir = directory,
            JournalGroupCommitMaxWait = TimeSpan.FromMilliseconds(2),
            JournalGroupCommitMaxBatch = 32,
        };
        var recovery = WalRecovery.Prepare(directory, new State(), [], token);
        _options = options;
        _ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        try
        {
            Journal = new WalCoordinator(options, _ledger, (recovery, new AsyncManualResetEvent(true)), 32, NullLoggerFactory.Instance, TimeProvider.System, Writer);
        }
        catch
        {
            Writer.Dispose();
            _ledger.Dispose();
            throw;
        }
    }

    internal WalCoordinator Journal { get; }

    internal StallableJournalSegmentWriter Writer { get; } = new();

    public async ValueTask DisposeAsync()
    {
        try
        {
            Writer.ReleaseAll();
            await Journal.DisposeAsync();
        }
        finally
        {
            _ledger.Dispose();
        }
    }

    internal static string Describe(IEnumerable<string> keys)
    {
        var sorted = new List<string>(keys);
        sorted.Sort(StringComparer.Ordinal);
        return string.Join(',', sorted);
    }

    internal async Task<string> RecoverAsync(CancellationToken token)
    {
        var state = await _ledger.ReadCurrentOrDefaultAsync(token);
        var keys = new HashSet<string>(StringComparer.Ordinal);
        foreach (var record in WalRecovery.Prepare(_options.DataDir, state, [], token).Replay(token))
        {
            if (record.Operation == JournalOperationKind.Put)
                _ = keys.Add(record.Key.ToString());
            else if (record.Operation == JournalOperationKind.Remove)
                _ = keys.Remove(record.Key.ToString());
        }

        return Describe(keys);
    }
}
