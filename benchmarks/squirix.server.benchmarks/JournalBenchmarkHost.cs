using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Node.App;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Threading;

namespace Squirix.Server.Benchmarks;

/// <summary>Hosts a journal coordinator for journal benchmarks.</summary>
[Immutable]
internal sealed class JournalBenchmarkHost : IAsyncDisposable
{
    private readonly TempDirectory _dir;
    private readonly Ledger _manifestStore;

    private JournalBenchmarkHost(TempDirectory dir, WalCoordinator coordinator, Ledger manifestStore, DurableMutationExecutor executor)
    {
        _dir = dir;
        Coordinator = coordinator;
        Executor = executor;
        _manifestStore = manifestStore;
    }

    internal WalCoordinator Coordinator { get; }

    internal DurableMutationExecutor Executor { get; }

    public async ValueTask DisposeAsync()
    {
        await Coordinator.DisposeAsync().ConfigureAwait(false);
        _manifestStore.Dispose();
        _dir.Dispose();
    }

    internal static async Task<JournalBenchmarkHost> CreateAsync(string tempDirectoryPrefix, PersistenceOptions options, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(tempDirectoryPrefix);
        ArgumentNullException.ThrowIfNull(options);

        var dir = new TempDirectory(tempDirectoryPrefix);
        var persistence = options with { DataDir = dir };
        var manifestStore = new Ledger(persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var manifest = await manifestStore.ReadCurrentOrDefaultAsync(cancellationToken).ConfigureAwait(false);
        var (coordinator, executor) = Open(persistence, manifest, manifestStore, null, cancellationToken);
        return new JournalBenchmarkHost(dir, coordinator, manifestStore, executor);
    }

    internal static (WalCoordinator Journal, DurableMutationExecutor Executor) Open(
        PersistenceOptions options,
        State manifest,
        Ledger ledger,
        IJournalSegmentWriter? device,
        CancellationToken cancellationToken)
    {
        var clock = TimeProvider.System;
        if (BenchmarkCache.Create<string>(clock) is not AcorinCacheAdapter<string> routing)
            throw new InvalidOperationException("Expected Acorin routing.");

        var recovery = JournalCoordinatorFactory.PrepareHosted(options, manifest, [], cancellationToken);
        var journal = new WalCoordinator(options, ledger, (recovery, new AsyncManualResetEvent(true)), routing.MutationGroupCount, NullLoggerFactory.Instance, clock, device);
        var executor = new DurableMutationExecutor(journal, NullLogger<DurableMutationExecutor>.Instance)
        {
            Wal = new WalMutationRoute(journal.ReadyQueue, routing.MutationGroupIndex),
        };
        return (journal, executor);
    }
}
