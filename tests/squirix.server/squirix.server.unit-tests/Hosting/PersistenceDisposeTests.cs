using System;
using System.Diagnostics.Metrics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.Threading;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>
/// Host disposal over a journal whose dispose fails (a leaked journal I/O thread): the journal host logs the failure and the container keeps
/// disposing the persistence runtime instead of aborting.
/// </summary>
[Immutable]
public sealed class PersistenceDisposeTests : IsolatedStorageTestBase
{
    private const int JournalDisposeFailedEventId = 3016;

    /// <summary>A throwing journal dispose is reported at error level with the journal failure as its cause.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JournalDisposeFailureLoggedAsError(CancellationToken cancellationToken)
    {
        using var meter = new Meter("test-persistence-dispose-log");
        var log = new EventRecordingLogger();
        var provider = await BuildProviderAsync(meter, log, cancellationToken);
        var failure = AttachThrowingJournal(provider);

        await provider.DisposeAsync();

        var entry = log.Find(JournalDisposeFailedEventId);

        _ = await Assert.That(entry?.Level).IsEqualTo(ServerLogLevel.Error);
        _ = await Assert.That(entry?.Cause).IsSameReferenceAs(failure);
    }

    /// <summary>The journal host is disposed while the ledger and the replica group logs are still open, and both are released afterwards.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JournalDisposedBeforeStorageOwners(CancellationToken cancellationToken)
    {
        using var meter = new Meter("test-persistence-dispose-order");
        var services = new TestServiceCollection();
        _ = services.AddSingleton(TimeProvider.System);
        _ = services.AddSingleton(meter);
        _ = services.AddPersistenceServices(new PersistenceOptions { DataDir = Dir }, false);
        _ = services.AddSingleton(static sp => new ReplicaGroupRegistry(
            sp.GetRequiredService<PersistenceOptions>().DataDir,
            ["group-a"],
            2,
            new byte[32],
            1UL,
            sp.GetRequiredService<IServerLoggerFactory>(),
            new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        { ElectionClock = TimeProvider.System });
        var provider = services.BuildServiceProvider();

        // Same order as node startup: the registry is resolved first, then persistence and the group logs open.
        var registry = provider.GetRequiredService<ReplicaGroupRegistry>();
        await PersistenceServiceRegistration.OpenPersistenceAsync(provider, cancellationToken);
        await registry.OpenAsync(cancellationToken);
        var ledger = provider.GetRequiredService<Ledger>();
        var groupLog = GroupLogFile.ActivePath(Dir, "group-a");
        var openAtJournalDispose = false;
        var host = provider.GetRequiredService<JournalCoordinatorHost>();
        var journal = host.Coordinator;
        var expectations = IJournalCoordinator.Mock(MockBehavior.Strict);
        _ = expectations.DisposeAsync().ReturnsAsync(async () =>
        {
            _ = await ledger.ReadCurrentOrDefaultAsync(cancellationToken);
            openAtJournalDispose = !CanLockExclusively(groupLog);
            await journal.DisposeAsync();
        });
        host.Attach(expectations.Object);

        await provider.DisposeAsync();

        _ = await Assert.That(openAtJournalDispose).IsTrue();
        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(
            ledger.ReadCurrentOrDefaultAsync(cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(CanLockExclusively(groupLog)).IsTrue();
    }

    /// <summary>A throwing journal dispose neither escapes the container nor skips the manifest ledger.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LedgerDisposedWhenJournalDisposeThrows(CancellationToken cancellationToken)
    {
        using var meter = new Meter("test-persistence-dispose");
        var provider = await BuildProviderAsync(meter, null, cancellationToken);
        var ledger = provider.GetRequiredService<Ledger>();
        _ = AttachThrowingJournal(provider);

        await provider.DisposeAsync();

        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(
            ledger.ReadCurrentOrDefaultAsync(cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    /// <summary>The ledger stays open while the journal is disposed even when the journal host is resolved before the ledger.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LedgerOutlivesHostResolvedFirst(CancellationToken cancellationToken)
    {
        using var meter = new Meter("test-persistence-host-first");
        var provider = BuildUnopenedProvider(meter, null);

        // Resolving the host before anything resolves the ledger is the order that used to dispose the ledger first.
        var host = provider.GetRequiredService<JournalCoordinatorHost>();
        await PersistenceServiceRegistration.OpenPersistenceAsync(provider, cancellationToken);
        var ledger = provider.GetRequiredService<Ledger>();
        var journal = host.Coordinator;
        Exception? readFailure = null;
        var expectations = IJournalCoordinator.Mock(MockBehavior.Strict);
        _ = expectations.DisposeAsync().ReturnsAsync(async () =>
        {
            readFailure = await ledger.ReadCurrentOrDefaultAsync(cancellationToken).CaptureFailureAsync(static ex => ex is ObjectDisposedException);
            await journal.DisposeAsync();
        });
        host.Attach(expectations.Object);

        await provider.DisposeAsync();

        _ = await Assert.That(readFailure).IsNull();
        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(
            ledger.ReadCurrentOrDefaultAsync(cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    /// <summary>Opening storage a second time is refused.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OpeningStorageTwiceThrows(CancellationToken cancellationToken)
    {
        using var meter = new Meter("test-persistence-open-twice");
        await using var provider = await BuildProviderAsync(meter, null, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            PersistenceServiceRegistration.OpenPersistenceAsync(provider, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    /// <summary>Resolving the journal before storage is opened fails with an explicit error instead of a null journal.</summary>
    [Test]
    public async Task ResolvingJournalBeforeOpenThrows()
    {
        using var meter = new Meter("test-persistence-unopened");
        await using var provider = BuildUnopenedProvider(meter, null);

        var thrown = NodeExceptionAssert.For<InvalidOperationException>().Throws(provider, static services => _ = services.GetRequiredService<IJournalCoordinator>());

        _ = await Assert.That(thrown.Message).Contains("MapSquirixServerAsync", StringComparison.Ordinal);
    }

    /// <summary>Hands the journal host a journal whose dispose fails over the real journal it owns.</summary>
    /// <param name="provider">The persistence service provider.</param>
    /// <returns>The failure the journal dispose throws.</returns>
    private static TimeoutException AttachThrowingJournal(IServiceProvider provider)
    {
        var host = provider.GetRequiredService<JournalCoordinatorHost>();
        var failure = new TimeoutException("journal I/O thread is still alive after shutdown; writer, ring, and gates are leaked.");
        AttachThrowingJournal(host, host.Coordinator, failure);
        return failure;
    }

    /// <summary>Hands <paramref name="host" /> a journal that disposes <paramref name="journal" /> and then fails, as a journal whose I/O thread leaked on shutdown does.</summary>
    /// <param name="host">The journal host.</param>
    /// <param name="journal">The real journal, taken before the host hands out the throwing one.</param>
    /// <param name="failure">The failure the dispose throws.</param>
    private static void AttachThrowingJournal(JournalCoordinatorHost host, IJournalCoordinator journal, TimeoutException failure)
    {
        var expectations = IJournalCoordinator.Mock(MockBehavior.Strict);
        _ = expectations.DisposeAsync().ReturnsAsync(async () =>
        {
            await journal.DisposeAsync();
            throw failure;
        });
        host.Attach(expectations.Object);
    }

    /// <summary>Tells whether <paramref name="path" /> can be opened for exclusive access, which fails while a durability worker holds it open.</summary>
    /// <param name="path">The file to probe.</param>
    /// <returns><see langword="true" /> when no other handle keeps the file open.</returns>
    private static bool CanLockExclusively(string path)
    {
        try
        {
            using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
            return true;
        }
        catch (IOException)
        {
            return false;
        }
    }

    private async Task<NodeProvider> BuildProviderAsync(Meter meter, EventRecordingLogger? log, CancellationToken cancellationToken)
    {
        var provider = BuildUnopenedProvider(meter, log);
        await PersistenceServiceRegistration.OpenPersistenceAsync(provider, cancellationToken);
        return provider;
    }

    private NodeProvider BuildUnopenedProvider(Meter meter, EventRecordingLogger? log)
    {
        var services = new TestServiceCollection();

        _ = services.AddSingleton(TimeProvider.System);
        _ = services.AddSingleton(meter);
        _ = services.AddPersistenceServices(new PersistenceOptions { DataDir = Dir }, false);
        if (log != null)
            _ = services.AddSingleton<IServerLoggerFactory>(_ => new FixedLoggerFactory(log));
        return services.BuildServiceProvider();
    }
}
