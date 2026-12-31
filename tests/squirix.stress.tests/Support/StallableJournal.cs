using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Threading;

namespace Squirix.StressTests.Support;

/// <summary>Real WAL writer and manifest for the snapshot cut workload.</summary>
[Mutable]
internal sealed class StallableJournal : IAsyncDisposable
{
    private readonly Ledger _ledger;

    internal StallableJournal(string directory, CancellationToken token)
    {
        var options = new PersistenceOptions
        {
            DataDir = directory,
            JournalGroupCommitMaxWait = TimeSpan.FromMilliseconds(2),
            JournalGroupCommitMaxBatch = 32,
        };
        var recovery = WalRecovery.Prepare(directory, new State(), [], token);
        _ledger = new Ledger(options, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        try
        {
            Journal = new WalCoordinator(options, _ledger, (recovery, new AsyncManualResetEvent(true)), 32, NullLoggerFactory.Instance, TimeProvider.System);
        }
        catch
        {
            _ledger.Dispose();
            throw;
        }
    }

    internal WalCoordinator Journal { get; }

    public async ValueTask DisposeAsync()
    {
        try
        {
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
}
