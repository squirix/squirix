using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.LocalCache;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.MemoryPressure;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.LedGroupsTestKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>The leader sweep expires the owned keys no read touches, through committed tombstones, and nothing else.</summary>
public sealed class ReplicaExpirationSweepTests : ServerUnitTestBase
{
    private const string CacheName = "cache";

    /// <summary>The event id of a failed sweep pass.</summary>
    private const int SweepFailedEventId = 4033;

    /// <summary>The event id of a sweep stopped by the host.</summary>
    private const int SweepStoppedEventId = 4034;

    private static readonly DateTimeOffset Start = new(2030, 1, 1, 0, 0, 0, TimeSpan.Zero);
    private static readonly TimeSpan Ttl = TimeSpan.FromSeconds(60);

    /// <summary>A follower skips the expiry queue until it gains leadership, then expires the waiting key.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SweepStartsListingAfterPromotion(CancellationToken cancellationToken)
    {
        const string group = "n2";
        const ulong term = 2;
        using var dir = new TempDirectory("squirix-expiry-promotion");
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        await using var registry = await OpenRegistryAsync(dir, Groups, null, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        var cache = new ClientCache<StoredValue>(physical, physical);
        var owners = Owners();
        var authority = new ReplicaLeaderTable(registry, "n1", OwnerRouters.Locator("n1", "n2", "n3"));
        await using var committers = new ReplicaGroupCommitters(
            id => CreateElectedCommitter(registry, id, new ScriptedGateway(), cache, new ReplicaGroupApplier(cache, NullLogger.Instance, id, "n1")),
            authority,
            "n1",
            owners,
            clock);
        var keys = new CountingExpiredKeys(physical.ExpiredKeys, 1);
        using var sweep = new ReplicaExpirationSweepService(committers, keys, owners, new EventRecordingLogger());
        await cache.SetEntryAsync(NewOperationId(), CacheName, "b", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl);

        _ = await Assert.That((await sweep.SweepPassAsync(cancellationToken)).Expired).IsEqualTo(0);
        _ = await Assert.That(keys.Calls).IsEqualTo(0);
        _ = await Assert.That(Raw(physical, "b", cancellationToken)).IsNotNull();

        _ = await Assert.That(registry.TryGetLog(group, out var log)).IsTrue();
        _ = await log!.ObserveTermAsync(term, cancellationToken);
        _ = await Assert.That(await committers.PromoteAsync(group, term, cancellationToken)).IsTrue();
        var election = registry.StateFor(group);
        election.SetElectionDriven(true);
        _ = election.BecomeLeader(term);
        _ = election.GrantAuthority(term);

        _ = await Assert.That((await sweep.SweepPassAsync(cancellationToken)).Expired).IsEqualTo(1);
        _ = await Assert.That(keys.Calls).IsEqualTo(1);
        _ = await Assert.That(Raw(physical, "b", cancellationToken)).IsNull();
    }

    /// <summary>A committer disposed under the pass fails the chunk as a failure of the pass, which is logged, instead of ending the sweep with an exception.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposedCommitterFailsPass(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-disposed");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        var committer = CreateCommitter(registry, new ScriptedGateway(), new ClientCache<StoredValue>(physical, physical), clock);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "a", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl);
        var log = new EventRecordingLogger();
        using var sweep = CreateSweep(committer, physical, log);
        await committer.DisposeAsync();

        var expired = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        _ = await Assert.That(expired).IsEqualTo(0);
        _ = await Assert.That(log.Count(SweepFailedEventId)).IsEqualTo(1);
        _ = await Assert.That(Raw(physical, "a", cancellationToken)).IsNotNull();
    }

    /// <summary>
    /// A led group whose tombstone cannot commit is logged once and skipped for the rest of the pass, so the expired key of the other led
    /// group is still removed.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedGroupDoesNotStopOtherGroup(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-isolated");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, Groups, null, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        var ofN1 = new ScriptedGateway();
        await using var committers = LeadTwo(registry, (ofN1, new ScriptedGateway()), new ClientCache<StoredValue>(physical, physical), clock);
        await committers.For("n1").CommitSetAsync(NewOperationId(), CacheName, "a", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await committers.For("n2").CommitSetAsync(NewOperationId(), CacheName, "b", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        ofN1.Set("n2", FollowerMode.Down);
        ofN1.Set("n3", FollowerMode.Down);
        clock.Advance(Ttl);
        var log = new EventRecordingLogger();
        using var sweep = new ReplicaExpirationSweepService(committers, physical.ExpiredKeys, Owners(), log);

        var expired = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        _ = await Assert.That(expired).IsEqualTo(1);
        _ = await Assert.That(log.Count(SweepFailedEventId)).IsEqualTo(1);
        _ = await Assert.That(Raw(physical, "a", cancellationToken)).IsNotNull();
        _ = await Assert.That(Raw(physical, "b", cancellationToken)).IsNull();
    }

    /// <summary>A key the committer finds live is not counted, so a pass that lists a live key beside expired ones ends short and does not repeat.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LiveKeyDoesNotCountTowardFullPass(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-live");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), new ClientCache<StoredValue>(physical, physical), clock);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "live", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v")), cancellationToken);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "x", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "y", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl);
        var listings = new CountingExpiredKeys(physical.ExpiredKeys, 1, new CacheKey(CacheName, "live"));
        using var sweep = new ReplicaExpirationSweepService(LeadOwn(committer), listings, LocatorOf("n1"), new EventRecordingLogger()) { MaxPerPass = 2, Interval = TimeSpan.FromMilliseconds(25) };

        var expired = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        _ = await Assert.That(expired).IsEqualTo(1);
        _ = await Assert.That(Raw(physical, "live", cancellationToken)).IsNotNull();
        _ = await Assert.That(Raw(physical, "x", cancellationToken)).IsNull();
        _ = await Assert.That(Raw(physical, "y", cancellationToken)).IsNotNull();
    }

    /// <summary>A pass stops after the most keys it may expire; the next pass expires the rest.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PassStopsAtMaxPerPass(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-max");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), new ClientCache<StoredValue>(physical, physical), clock);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "a", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "b", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "c", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl);
        using var sweep = CreateSweep(committer, physical, new EventRecordingLogger());

        var first = (await sweep.SweepPassAsync(cancellationToken)).Expired;
        var second = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        _ = await Assert.That((first, second)).IsEqualTo((2, 1));
        ILocalCacheStats stats = physical;
        _ = await Assert.That(stats.EntryCount).IsEqualTo(0);
    }

    /// <summary>A ring change between the listing and the grouping does not fault the pass: the key is expired through the group the listing resolved.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RingChangeAfterListingDoesNotFaultPass(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-ring-change");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), new ClientCache<StoredValue>(physical, physical), clock);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "a", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        clock.Advance(Ttl);
        var lookups = 0;
        var locator = INodeLocator.Mock(MockBehavior.Strict);
        _ = locator.GetOwner(Arg.Any<string>(), Arg.Any<string>()).Returns((_, _) => Interlocked.Increment(ref lookups) == 1 ? "n1" : "n2");
        using var sweep = new ReplicaExpirationSweepService(LeadOwn(committer), physical.ExpiredKeys, locator.Object, new EventRecordingLogger()) { MaxPerPass = 2, Interval = TimeSpan.FromMilliseconds(25) };

        var expired = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        _ = await Assert.That(expired).IsEqualTo(1);
        _ = await Assert.That(Raw(physical, "a", cancellationToken)).IsNull();
    }

    /// <summary>
    /// A node leading two groups expires the keys of each through the committer of its group, in one pass, and leaves the key of a group it
    /// only follows in place.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SweepExpiresEachLedGroup(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-led");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, Groups, null, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        var local = new ClientCache<StoredValue>(physical, physical);
        await using var committers = LeadTwo(registry, (new ScriptedGateway(), new ScriptedGateway()), local, clock);
        await committers.For("n1").CommitSetAsync(NewOperationId(), CacheName, "a", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await committers.For("n2").CommitSetAsync(NewOperationId(), CacheName, "b", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        physical.Set(new CacheKey(CacheName, "c"), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, Start.UtcDateTime), cancellationToken);
        clock.Advance(Ttl);
        using var sweep = new ReplicaExpirationSweepService(committers, physical.ExpiredKeys, Owners(), new EventRecordingLogger());

        var expired = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        _ = await Assert.That(expired).IsEqualTo(2);
        _ = await Assert.That((Raw(physical, "a", cancellationToken), Raw(physical, "b", cancellationToken))).IsEqualTo((null, null));
        _ = await Assert.That(Raw(physical, "c", cancellationToken)).IsNotNull();
        await SequenceAssert.EqualAsync(["a", "a"], await KeysAsync(registry, "n1", cancellationToken), StringComparer.Ordinal);
        await SequenceAssert.EqualAsync(["b", "b"], await KeysAsync(registry, "n2", cancellationToken), StringComparer.Ordinal);
    }

    /// <summary>A pass expires the owned keys past their deadline and leaves live keys and keys of followed groups in place.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SweepExpiresOwnedExpiredKeysOnly(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-owned");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), new ClientCache<StoredValue>(physical, physical), clock);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "expired", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "live", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v")), cancellationToken);
        physical.Set(new CacheKey(CacheName, "followed"), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, Start.UtcDateTime), cancellationToken);
        clock.Advance(Ttl);

        using var sweep = CreateSweep(committer, physical, new EventRecordingLogger());
        var expired = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        _ = await Assert.That(expired).IsEqualTo(1);
        _ = await Assert.That(Raw(physical, "expired", cancellationToken)).IsNull();
        _ = await Assert.That(Raw(physical, "live", cancellationToken)).IsNotNull();
        _ = await Assert.That(Raw(physical, "followed", cancellationToken)).IsNotNull();
    }

    /// <summary>A write that memory admission refused at the limit is admitted once the sweep expired the keys that filled the cache.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SweepMakesRoomForRefusedWrite(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-admission");
        using var meter = new Meter("squirix-expiry-sweep-admission");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var estimator = new CacheEntrySizeEstimator<StoredValue>();
        var physical = new PhysicalCache<StoredValue>(clock, estimator, expiry: CacheExpiryAuthority.CommittedRecords);
        var local = new ClientCache<StoredValue>(physical, physical);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), local, clock);
        var replicated = new ReplicatedCache(local, LeadOwn(committer));
        var storedBytes = estimator.EstimateBytes(new CacheKey(CacheName, "a"), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, Start.UtcDateTime + Ttl), false);
        var options = new PressureOptions { MaxEstimatedCacheBytes = 4 * storedBytes };
        var gate = new PressureGate(new StateEvaluator(options), new MemoryUsageAccounting(physical), "n1", meter);
        var admission = CachePipelineRegistration.CreateAdmissionDecorator(
            replicated,
            gate,
            estimator,
            Bind.To<ReplicaGroupRegistry, Func<string, string, string, bool>>(
                registry,
                static r => (cacheName, _, operationId) => r.HasRecordedOutcome("n1", cacheName, operationId)));
        foreach (var key in new[] { "a", "b", "c" })
            await admission.SetEntryAsync(NewOperationId(), CacheName, key, new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), null, cancellationToken);

        _ = await NodeAsyncAssert.ThrowsAsync<ResourceExhaustedException>(admission.SetEntryAsync(NewOperationId(), CacheName, "d", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), null, cancellationToken).AsTask(), TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        clock.Advance(Ttl);
        using var sweep = new ReplicaExpirationSweepService(LeadOwn(committer), physical.ExpiredKeys, LocatorOf("n1"), new EventRecordingLogger()) { MaxPerPass = 10 };
        _ = await sweep.SweepPassAsync(cancellationToken);
        await admission.SetEntryAsync(NewOperationId(), CacheName, "d", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), null, cancellationToken);

        ILocalCacheStats stats = physical;
        _ = await Assert.That(stats.EstimatedBytes).IsEqualTo(storedBytes);
    }

    /// <summary>A pass over a burst of expired keys commits them in chunks of the batch limit: one local append per chunk, not per key.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SweepOfBurstUsesOneAppendPerChunk(CancellationToken cancellationToken)
    {
        const int burst = ReplicaGroupCommitterCommits.MaxExpiriesPerCommit + 6;
        const int chunks = 2;
        using var dir = new TempDirectory("squirix-expiry-sweep-burst");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), new ClientCache<StoredValue>(physical, physical), clock);
        for (var i = 0; i < burst; i++)
            await committer.CommitSetAsync(NewOperationId(), CacheName, "key-" + i.ToString(CultureInfo.InvariantCulture), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);

        clock.Advance(Ttl);
        var appended = committer.LocalAppends.Snapshot().Appended;
        var locator = INodeLocator.Mock(MockBehavior.Strict);
        _ = locator.GetOwner(Arg.Any<string>(), Arg.Any<string>()).Returns("n1");
        using var sweep = new ReplicaExpirationSweepService(LeadOwn(committer), physical.ExpiredKeys, locator.Object, new EventRecordingLogger()) { MaxPerPass = burst };

        var expired = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        ILocalCacheStats stats = physical;
        _ = await Assert.That(expired).IsEqualTo(burst);
        _ = await Assert.That(committer.LocalAppends.Snapshot().Appended - appended).IsEqualTo(ulong.CreateChecked(chunks));
        _ = await Assert.That(stats.EntryCount).IsEqualTo(0);
    }

    /// <summary>The keys committed with a deadline release their accounted bytes once the sweep expires them; the live key keeps its own.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SweepReleasesBytesOfExpiredKeys(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-bytes");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var estimator = new CacheEntrySizeEstimator<StoredValue>();
        var physical = new PhysicalCache<StoredValue>(clock, estimator, expiry: CacheExpiryAuthority.CommittedRecords);
        ILocalCacheStats stats = physical;
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), new ClientCache<StoredValue>(physical, physical), clock);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "a", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "b", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "live", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v")), cancellationToken);
        var storedText = StoredValue.FromText("v");
        var liveBytes = estimator.EstimateBytes(new CacheKey(CacheName, "live"), new NodeCacheEntry<StoredValue>(storedText), false);
        var expiringBytes = estimator.EstimateBytes(new CacheKey(CacheName, "a"), new NodeCacheEntry<StoredValue>(storedText, 1, Start.UtcDateTime + Ttl), false);
        var before = stats.EstimatedBytes;
        clock.Advance(Ttl);
        using var sweep = CreateSweep(committer, physical, new EventRecordingLogger());

        var expired = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        _ = await Assert.That(expired).IsEqualTo(2);
        _ = await Assert.That(before).IsEqualTo(liveBytes + (2 * expiringBytes));
        _ = await Assert.That(stats.EstimatedBytes).IsEqualTo(liveBytes);
    }

    /// <summary>While a pass expires as many keys as it may, the next pass runs at once instead of after the interval.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SweepRepeatsWhilePassIsFull(CancellationToken cancellationToken)
    {
        const int keys = 5;
        const int listingsOfThreePassesAndNextTick = 4;
        using var dir = new TempDirectory("squirix-expiry-sweep-repeat");
        var clock = new DueTimerClock(TimeSpan.FromMilliseconds(25));
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), new ClientCache<StoredValue>(physical, physical), clock);
        for (var i = 0; i < keys; i++)
            await committer.CommitSetAsync(NewOperationId(), CacheName, "key-" + i.ToString(CultureInfo.InvariantCulture), new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);

        clock.Advance(Ttl);
        var listings = new CountingExpiredKeys(physical.ExpiredKeys, listingsOfThreePassesAndNextTick);
        using var sweep = new ReplicaExpirationSweepService(LeadOwn(committer), listings, LocatorOf("n1"), new EventRecordingLogger()) { MaxPerPass = 2, Interval = TimeSpan.FromMilliseconds(25) };
        ILocalCacheStats stats = physical;

        await sweep.StartAsync(cancellationToken);
        _ = await Assert.That(await clock.TimerCreated.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken)).IsTrue();

        // Wait until the first tick is consumed before firing another: PeriodicTimer coalesces unconsumed ticks.
        // The first tick runs three passes (2, 2 and 1 keys), followed by the pass from the second tick.
        clock.Advance(TimeSpan.FromMilliseconds(25));
        await listings.FirstListing.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);
        clock.Advance(TimeSpan.FromMilliseconds(25));
        await listings.Reached.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, cancellationToken);

        await sweep.StopAsync(cancellationToken);
        _ = await Assert.That(listings.Calls).IsEqualTo(listingsOfThreePassesAndNextTick);
        _ = await Assert.That(stats.EntryCount).IsEqualTo(0);
    }

    /// <summary>A sweep stopped by the host ends without a failure and logs one shutdown line.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SweepStopsCleanly(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-stop");
        var clock = new DueTimerClock(TimeSpan.FromMilliseconds(25));
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), new ClientCache<StoredValue>(physical, physical), clock);
        var log = new EventRecordingLogger();
        using var sweep = CreateSweep(committer, physical, log);

        await sweep.StartAsync(cancellationToken);

        // The host starts the loop in the background: stop it only once it waits for its first pass.
        _ = await Assert.That(await clock.TimerCreated.WaitAsync(TimeSpan.FromSeconds(10), cancellationToken)).IsTrue();
        await sweep.StopAsync(cancellationToken);

        _ = await Assert.That(sweep.ExecuteTask!.IsCompletedSuccessfully).IsTrue();
        _ = await Assert.That(log.Count(SweepStoppedEventId)).IsEqualTo(1);
        _ = await Assert.That(log.Count(SweepFailedEventId)).IsEqualTo(0);
    }

    /// <summary>A pass whose tombstone cannot commit stops there, keeps the entries, and logs one failure.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SweepStopsOnRefusal(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-expiry-sweep-refused");
        var clock = new FakeTimeProvider(Start);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        var physical = new PhysicalCache<StoredValue>(clock, new CacheEntrySizeEstimator<StoredValue>(), expiry: CacheExpiryAuthority.CommittedRecords);
        var gateway = new ScriptedGateway();
        await using var committer = CreateCommitter(registry, gateway, new ClientCache<StoredValue>(physical, physical), clock);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "a", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        await committer.CommitSetAsync(NewOperationId(), CacheName, "b", new NodeCacheEntry<StoredValue>(StoredValue.FromText("v"), 1, null, Ttl), cancellationToken);
        gateway.Set("n2", FollowerMode.Down);
        gateway.Set("n3", FollowerMode.Down);
        clock.Advance(Ttl);
        var log = new EventRecordingLogger();

        using var sweep = CreateSweep(committer, physical, log);
        var expired = (await sweep.SweepPassAsync(cancellationToken)).Expired;

        _ = await Assert.That(expired).IsEqualTo(0);
        _ = await Assert.That(log.Count(SweepFailedEventId)).IsEqualTo(1);
        _ = await Assert.That(Raw(physical, "a", cancellationToken)).IsNotNull();
        _ = await Assert.That(Raw(physical, "b", cancellationToken)).IsNotNull();
    }

    private static ReplicaExpirationSweepService CreateSweep(ReplicaGroupCommitter committer, PhysicalCache<StoredValue> physical, EventRecordingLogger log)
    {
        var locator = INodeLocator.Mock(MockBehavior.Strict);
        _ = locator.GetOwner(Arg.Any<string>(), Arg.Any<string>()).Returns(static (_, key) => string.Equals(key, "followed", StringComparison.Ordinal) ? "n2" : "n1");
        return new ReplicaExpirationSweepService(LeadOwn(committer), physical.ExpiredKeys, locator.Object, log) { MaxPerPass = 2, Interval = TimeSpan.FromMilliseconds(25) };
    }

    private static INodeLocator LocatorOf(string owner)
    {
        var locator = INodeLocator.Mock(MockBehavior.Strict);
        _ = locator.GetOwner(Arg.Any<string>(), Arg.Any<string>()).Returns(owner);
        return locator.Object;
    }

    private static NodeCacheEntry<StoredValue>? Raw(PhysicalCache<StoredValue> physical, string key, CancellationToken cancellationToken) =>
        physical.RawReader.GetEntryRaw(new CacheKey(CacheName, key), cancellationToken);

    /// <summary>Expired-key lookup that counts its listings, signals the listing it is asked to, and can put a fixed key first in every list.</summary>
    private sealed class CountingExpiredKeys : ILocalCacheExpiredKeys
    {
        private readonly ILocalCacheExpiredKeys _inner;
        private readonly TaskCompletionSource _firstListing = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly CacheKey? _leading;
        private readonly TaskCompletionSource _reached = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly int _signalAt;
        private int _calls;

        internal CountingExpiredKeys(ILocalCacheExpiredKeys inner, int signalAt, CacheKey? leading = null)
        {
            _inner = inner;
            _signalAt = signalAt;
            _leading = leading;
        }

        internal int Calls => Volatile.Read(ref _calls);

        internal Task FirstListing => _firstListing.Task;

        internal Task Reached => _reached.Task;

        public IReadOnlyList<CacheKey> ListExpired(DateTime nowUtc, int max, Func<CacheKey, bool> include)
        {
            var call = Interlocked.Increment(ref _calls);
            if (call == 1)
                _ = _firstListing.TrySetResult();

            var listed = new List<CacheKey>(max);
            if (_leading is { } leading)
                listed.Add(leading);

            listed.AddRange(_inner.ListExpired(nowUtc, max - listed.Count, include));
            if (call == _signalAt)
                _ = _reached.TrySetResult();

            return listed;
        }

        public int RemoveExpired() => _inner.RemoveExpired();
    }
}
