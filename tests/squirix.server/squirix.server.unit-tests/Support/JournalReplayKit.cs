using System;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Storage.Snapshot.Binary;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Threading;
using Squirix.Server.Utils;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.UnitTests.Support;

/// <summary>
/// Writes cache mutations through a local-owner journal decorator on a controllable clock, then recovers the journal, so replay tests
/// share one harness: the persistence options, the millisecond-aligned write clock and the recovery wiring.
/// </summary>
/// <remarks>
/// Write clocks start at a fixed instant unrelated to real time: recovery and snapshot load judge expiry on the clock they
/// are given, so a test that passed only because the host clock agreed would fail here.
/// </remarks>
[Immutable]
internal sealed class JournalReplayKit
{
    internal const string CacheName = "cache";
    internal const string Key = "k";

    /// <summary>The instant every write clock starts from, far from real time.</summary>
    internal static readonly DateTimeOffset WriteEpoch = new(2000, 1, 1, 12, 0, 0, TimeSpan.Zero);

    internal JournalReplayKit(string dir, bool groupCommit = false, int journalMaxTotalBytesMb = 0, int journalMaxSegmentMb = 1)
    {
        Dir = dir;
        Persistence = new PersistenceOptions
        {
            DataDir = dir,
            JournalMaxSegmentMb = journalMaxSegmentMb,
            JournalMaxTotalBytesMb = journalMaxTotalBytesMb,
            JournalGroupCommitMaxWait = groupCommit ? TimeSpan.FromMilliseconds(1) : TimeSpan.Zero,
            JournalGroupCommitMaxBatch = groupCommit ? 32 : 1,
        };
    }

    /// <summary>Gets the persistence options every write and recovery uses.</summary>
    internal PersistenceOptions Persistence { get; }

    /// <summary>Gets the data directory.</summary>
    private string Dir { get; }

    /// <summary>Creates a restart clock at <see cref="WriteEpoch" />: a write clock started at a negative offset restarts that much later.</summary>
    /// <returns>The clock.</returns>
    internal static FakeTimeProvider CreateRestartClock() => new(WriteEpoch);

    /// <summary>Creates a write clock relative to <see cref="WriteEpoch" />, with a configurable sub-millisecond offset.</summary>
    /// <param name="startOffset">The offset from <see cref="WriteEpoch" />.</param>
    /// <param name="extraTicks">Ticks added after the alignment, to start off the millisecond boundary.</param>
    /// <returns>The clock.</returns>
    internal static FakeTimeProvider CreateWriteClock(TimeSpan startOffset, long extraTicks = 0)
    {
        var now = WriteEpoch.Add(startOffset);
        return new FakeTimeProvider(now.AddTicks(-(now.Ticks % TimeSpan.TicksPerMillisecond) + extraTicks));
    }

    /// <summary>Counts the records in the journal.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The record count.</returns>
    internal int CountJournalRecords(CancellationToken cancellationToken)
    {
        var count = 0;
        using var records = WalTestJournal.Replay(Dir, cancellationToken).GetEnumerator();
        while (records.MoveNext())
            count++;

        return count;
    }

    /// <summary>Opens a local-owner decorator over a fresh physical cache and a journal.</summary>
    /// <param name="clock">The clock the decorator and the cache share.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The open session.</returns>
    internal async Task<Session> OpenAsync(FakeTimeProvider clock, CancellationToken cancellationToken)
    {
        var manifestStore = new Ledger(Persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var journal = await WalTestJournal.OpenAsync(Persistence, manifestStore, new WriteClock(clock), cancellationToken);
        var physical = TestCache.Create<string>(clock);
        var cache = new JournalLoggingCacheDecorator<string>(
            new RequestCacheAdapter<string>(physical),
            WalTestJournal.Executor(journal),
            clock,
            physical.RawReader);
        return new Session(manifestStore, journal, physical, cache, clock);
    }

    /// <summary>Reads the last put record of the journal.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The decoded entry of the last put record.</returns>
    /// <exception cref="InvalidOperationException">The journal holds no decodable put record.</exception>
    internal NodeCacheEntry<string> ReadLastJournaledPut(CancellationToken cancellationToken)
    {
        NodeCacheEntry<string>? last = null;
        using var records = WalTestJournal.Replay(Dir, cancellationToken).GetEnumerator();
        while (records.MoveNext())
        {
            if (records.Current.Operation == JournalOperationKind.Put && JournalEntryPayload.TryDecode<string>(records.Current.PutEntryBytes.Span, out var entry, out _))
                last = entry;
        }

        return ThrowHelper.Required(last, "The journal holds no decodable put record.");
    }

    /// <summary>Recovers the journal into a fresh cache.</summary>
    /// <param name="clock">The clock of the recovered cache.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The recovered cache.</returns>
    internal Task<ICacheOwner<string>> RecoverAsync(TimeProvider clock, CancellationToken cancellationToken) =>
        RecoverAsync(clock, CacheExpiryAuthority.LocalClock, cancellationToken);

    /// <summary>Recovers the journal into a fresh cache with the given expiry authority throughout.</summary>
    /// <param name="clock">The clock of the recovered cache.</param>
    /// <param name="expiry">Who decides expiry in the recovery and the recovered cache.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The recovered cache.</returns>
    internal async Task<ICacheOwner<string>> RecoverAsync(TimeProvider clock, CacheExpiryAuthority expiry, CancellationToken cancellationToken) =>
        (await RecoverWithPlanAsync(clock, expiry, cancellationToken)).Cache;

    internal async Task<(ICacheOwner<string> Cache, WalRecovery Plan)> RecoverWithPlanAsync(
        TimeProvider clock,
        CacheExpiryAuthority expiry,
        CancellationToken cancellationToken)
    {
        using var manifestStore = new Ledger(Persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var cache = TestCache.Create<string>(clock, committedRecords: expiry == CacheExpiryAuthority.CommittedRecords);
        var dependencies = new RecoveryDependencies<string>(Persistence, manifestStore, cache, new AsyncManualResetEvent(true), StoreFactory.CreateReader(), clock)
        {
            Expiry = expiry,
        };
        var plan = await WalTestJournal.PrepareAsync(Persistence, manifestStore, cancellationToken);
        await new RecoveryService<string>(new RecoveryOptions { BlockOnStart = true }, NullLogger<RecoveryService<string>>.Instance, dependencies)
        {
            Wal = plan,
        }.StartAsync(cancellationToken);
        return (cache, plan);
    }

    /// <summary>Recovers the journal into a fresh cache of any value type.</summary>
    /// <typeparam name="T">The cache value type.</typeparam>
    /// <param name="clock">The clock of the recovered cache.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The recovered cache.</returns>
    internal Task<ICacheOwner<T>> RecoverAsync<T>(TimeProvider clock, CancellationToken cancellationToken)
    {
        ICacheOwner<T> cache;
        if (typeof(T) == typeof(StoredValue))
        {
            var adapter = TestCache.CreateStoredValue(clock);
            cache = Unsafe.As<ICacheOwner<StoredValue>, ICacheOwner<T>>(ref adapter);
        }
        else
        {
            cache = TestCache.Create<T>(clock);
        }

        return RecoverIntoAsync(cache, clock, cancellationToken);
    }

    internal Task<ICacheOwner<T>> RecoverIntoAsync<T>(ICacheOwner<T> cache, TimeProvider clock, CancellationToken cancellationToken) =>
        RecoverIntoAsync(cache, clock, CacheExpiryAuthority.LocalClock, cancellationToken);

    internal async Task<ICacheOwner<T>> RecoverIntoAsync<T>(ICacheOwner<T> cache, TimeProvider clock, CacheExpiryAuthority expiry, CancellationToken cancellationToken)
    {
        using var manifestStore = new Ledger(Persistence, NullLogger<Ledger>.Instance, NoOpRetentionFailureMetrics.Instance);
        var dependencies = new RecoveryDependencies<T>(Persistence, manifestStore, cache, new AsyncManualResetEvent(true), StoreFactory.CreateReader(), clock)
        {
            Expiry = expiry,
        };
        await new RecoveryService<T>(new RecoveryOptions { BlockOnStart = true }, NullLogger<RecoveryService<T>>.Instance, dependencies)
        {
            Wal = await WalTestJournal.PrepareAsync(Persistence, manifestStore, cancellationToken),
        }.StartAsync(cancellationToken);
        return cache;
    }

    /// <summary>Runs the mutation, which does not need the clock, against a local-owner decorator whose clock starts at <paramref name="startOffset" /> from real time.</summary>
    /// <param name="mutate">The mutation to journal.</param>
    /// <param name="readAfter">How far the clock advances before memory is read.</param>
    /// <param name="startOffset">The offset of the write clock start from <see cref="WriteEpoch" />.</param>
    /// <param name="extraTicks">Ticks added to the millisecond-aligned start.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The write clock start and the entry memory holds afterwards.</returns>
    internal Task<(DateTime WriteStart, NodeCacheEntry<string>? Memory)> WriteAsync(
        Func<JournalLoggingCacheDecorator<string>, CancellationToken, ValueTask> mutate,
        TimeSpan readAfter,
        TimeSpan startOffset,
        long extraTicks,
        CancellationToken cancellationToken) => WriteAsync((cache, _, ct) => mutate(cache, ct), readAfter, startOffset, extraTicks, cancellationToken);

    /// <summary>Runs the mutation against a local-owner decorator whose clock starts at <paramref name="startOffset" /> from real time.</summary>
    /// <param name="mutate">The mutation to journal.</param>
    /// <param name="readAfter">How far the clock advances before memory is read.</param>
    /// <param name="startOffset">The offset of the write clock start from <see cref="WriteEpoch" />.</param>
    /// <param name="extraTicks">Ticks added to the millisecond-aligned start.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The write clock start and the entry memory holds afterwards.</returns>
    internal async Task<(DateTime WriteStart, NodeCacheEntry<string>? Memory)> WriteAsync(
        Func<JournalLoggingCacheDecorator<string>, FakeTimeProvider, CancellationToken, ValueTask> mutate,
        TimeSpan readAfter,
        TimeSpan startOffset,
        long extraTicks,
        CancellationToken cancellationToken)
    {
        var clock = CreateWriteClock(startOffset, extraTicks);
        await using var session = await OpenAsync(clock, cancellationToken);
        var writeStart = clock.GetUtcNow().UtcDateTime;
        await mutate(session.Cache, clock, cancellationToken);
        clock.Advance(readAfter);
        return (writeStart, session.Physical.GetEntry(new CacheKey(CacheName, Key), cancellationToken));
    }

    /// <summary>Writes an entry with a one-hour deadline, cuts a snapshot that holds it, then runs the tail mutation after the cut.</summary>
    /// <param name="startOffset">The offset of the write clock start from <see cref="WriteEpoch" />.</param>
    /// <param name="ttl">The relative expiration of the entry the snapshot holds.</param>
    /// <param name="tail">The mutation journaled after the snapshot cut.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The write clock start.</returns>
    internal async Task<DateTime> WriteSnapshotThenTailAsync(
        TimeSpan startOffset,
        TimeSpan ttl,
        Func<JournalLoggingCacheDecorator<string>, CancellationToken, ValueTask> tail,
        CancellationToken cancellationToken)
    {
        var clock = CreateWriteClock(startOffset);
        await using var session = await OpenAsync(clock, cancellationToken);
        var coordinator = (await Assert.That(session.Journal).IsTypeOf<WalCoordinator>())!;
        var writeStart = clock.GetUtcNow().UtcDateTime;
        await session.Cache.SetEntryAsync(UnitMutationOpIds.Default, new CacheKey(CacheName, Key), new NodeCacheEntry<string>("v", expiration: ttl), cancellationToken);
        var snapshotted = await Assert.That(session.Physical.GetEntry(new CacheKey(CacheName, Key), cancellationToken)).IsNotNull();

        var cut = (session.ManifestStore, Writer: StoreFactory.CreateWriter(Persistence), Entry: snapshotted, Coordinator: coordinator, WriteStart: writeStart);
        _ = await coordinator.ExecuteSnapshotCutAsync(
            cut,
            static (state, _, _) => new ValueTask<(int ReplayFromSegment, ulong NextSequence)>((state.Coordinator.CurrentSegmentIndex, state.Coordinator.NextSequence)),
            static async (state, seqAtFlush, boundary, ct) =>
            {
                var previous = await state.ManifestStore.ReadCurrentOrDefaultAsync(ct).ConfigureAwait(false);
                var nextIndex = (previous.LastSnapshot?.Index ?? 0) + 1;
                var entry = new NodeCacheEntry<object?> { Value = state.Entry.Value, Version = state.Entry.Version, ExpiresUtc = state.Entry.ExpiresUtc };
                _ = await state.Writer.WriteSingleAsync(nextIndex, new CacheKey(CacheName, Key), entry, ct).ConfigureAwait(false);
                var updated = new State
                {
                    CurrentJournal = previous.CurrentJournal,
                    NextSequence = boundary.NextSequence,
                    LastSnapshot = new SnapshotRef
                    {
                        Index = nextIndex,
                        CreatedUtc = state.WriteStart,
                        LastAppliedSequence = seqAtFlush,
                        ReplayFromJournalSegment = boundary.ReplayFromSegment,
                    },
                };
                await state.ManifestStore.WriteAsync(updated, ct).ConfigureAwait(false);
                return updated.LastSnapshot;
            },
            cancellationToken);

        await tail(session.Cache, cancellationToken);
        return writeStart;
    }

    /// <summary>An open journal, physical cache and local-owner decorator; disposing it closes the journal.</summary>
    [Immutable]
    internal sealed class Session : IAsyncDisposable
    {
        internal Session(Ledger manifestStore, IJournalCoordinator journal, ICacheOwner<string> physical, JournalLoggingCacheDecorator<string> cache, FakeTimeProvider clock)
        {
            ManifestStore = manifestStore;
            Journal = journal;
            Physical = physical;
            Cache = cache;
            Clock = clock;
        }

        /// <summary>Gets the decorator under test.</summary>
        internal JournalLoggingCacheDecorator<string> Cache { get; }

        /// <summary>Gets the write clock.</summary>
        internal FakeTimeProvider Clock { get; }

        /// <summary>Gets the journal coordinator.</summary>
        internal IJournalCoordinator Journal { get; }

        /// <summary>Gets the manifest store.</summary>
        internal Ledger ManifestStore { get; }

        /// <summary>Gets the memory the decorator applies to.</summary>
        internal ICacheOwner<string> Physical { get; }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            await Journal.DisposeAsync();
            ManifestStore.Dispose();
        }
    }

    /// <summary>Uses the test clock for expiry and monotonic system time for the writer thread.</summary>
    private sealed class WriteClock : TimeProvider
    {
        private readonly TimeProvider _clock;

        internal WriteClock(TimeProvider clock)
        {
            _clock = clock;
        }

        public override DateTimeOffset GetUtcNow() => _clock.GetUtcNow();
    }
}
