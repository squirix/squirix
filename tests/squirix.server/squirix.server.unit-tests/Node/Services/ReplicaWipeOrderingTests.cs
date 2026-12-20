using System;
using System.Collections.Immutable;
using System.Diagnostics.Metrics;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Exercises state install against a physical replay already admitted by the old owner map.</summary>
public sealed class ReplicaWipeOrderingTests : ServerUnitTestBase
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    /// <summary>An empty target snapshot absorbs a historical write that was paused before reaching physical storage.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task WipeWaitsForReplayAdmittedUnderOldOwner(CancellationToken token)
    {
        const string ns = "cache";
        const string key = "{had-value}deleted-before-cutover";
        using var directory = new TempDirectory("squirix-replay-and-target-wipe");
        var source = Guid.NewGuid().ToString("N");
        var target = Guid.NewGuid().ToString("N");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var storage = new FusedWriteHarness(directory, journal);
        await using var log = new FollowerLog(Path.Join(directory, "source"), source, GroupComposition.Create(source), NullLogger<FollowerLog>.Instance, TimeProvider.System);
        await log.OpenSeededAsync(token);

        var owners = new ReceiverView(new HandoffInterval(RedisHashSlot.GetSlot(key), Guid.Parse(source), Guid.Parse(target), 1, 2, 3, null, null));
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var paused = PauseReplicaApply(storage, (ns, key), (entered, release));

        await using var registry = new ReplicaGroupRegistry(
            Path.Join(directory, "groups"), [source, target], 3, new byte[] { 1 }, 1, NullLoggerFactory.Instance, new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            ElectionClock = TimeProvider.System,
            EntryPolicy = new ReplicaEntryPolicy(Guid.NewGuid()),
        };
        using var meter = new Meter("replay-and-wipe");
        var appliers = new ReplicaGroupAppliers(
            registry, paused, "n1", NullLogger<ReplicaGroupAppliers>.Instance, new ReplicationMetrics(meter), owners, storage.Physical);
        await using var committers = new ReplicaGroupCommitters([], "n1", owners, TimeProvider.System);
        var snapshots = ISnapshotReadinessStatus.Mock(MockBehavior.Strict);
        _ = snapshots.HasFatalFailure.Returns(false);
        var sink = new ReplicaStateSink(
            appliers, committers, storage.Cache, new ReplicaGroupEntries(storage.Physical, owners), journal.Journal, snapshots.Object);

        await SeedSourceAsync(log, ns, key, token);
        _ = await Assert.That(await sink.EnterAsync(target, token)).IsTrue();

        try
        {
            var replay = appliers.For(source).CatchUpAsync(log, 0, 1, token);
            await entered.Task.WaitAsync(Bound, TimeProvider.System, token);
            var image = await PublishAsync(owners, sink);
            var wipe = sink.WipeStepAsync(target, 10, token).AsTask();
            var wipedWhilePaused = wipe.IsCompletedSuccessfully;
            _ = release.TrySetResult();
            await replay.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(await wipe.WaitAsync(Bound, TimeProvider.System, token)).IsEqualTo(ReplicaWipeStep.Done);
            _ = await sink.SealAsync(target, token);
            _ = await Assert.That(sink.ValidatesData(in image)).IsTrue();

            _ = await Assert.That(storage.Physical.GetEntry(new CacheKey(ns, key), token)).IsNull();
            _ = await Assert.That(wipedWhilePaused).IsFalse();
            await journal.ShutdownAsync();
            _ = await Assert.That((await storage.RecoverAsync(token)).GetEntry(new CacheKey(ns, key), token)).IsNull();
        }
        finally
        {
            _ = release.TrySetResult();
            sink.Leave(target);
        }
    }

    /// <summary>Concurrent snapshot installs cannot delete or resurrect a value after ownership changes.</summary>
    /// <param name="pendingWipe">Whether journal pressure delayed the old removal instead of an old write.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task SnapshotWipeOrdersBothGroups(bool pendingWipe, CancellationToken token)
    {
        const string key = "snapshot-key";
        using var directory = new TempDirectory("snapshot-owner-change");
        var intent = new HandoffInterval(RedisHashSlot.GetSlot(key), Guid.NewGuid(), Guid.NewGuid(), 1, 2, 3, null, null);
        var source = intent.Source.ToString("N");
        var target = intent.Target.ToString("N");
        var owners = new ReceiverView(intent);
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var storage = new FusedWriteHarness(directory, journal);
        await using var registry = new ReplicaGroupRegistry(
            Path.Join(directory, "groups"), [source, target], 3, new byte[] { 1 }, 1, NullLoggerFactory.Instance, new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            ElectionClock = TimeProvider.System,
            EntryPolicy = new ReplicaEntryPolicy(Guid.NewGuid()),
        };
        using var meter = new Meter("overlapping-installs");
        var appliers = new ReplicaGroupAppliers(
            registry, storage.Cache, "n1", NullLogger<ReplicaGroupAppliers>.Instance, new ReplicationMetrics(meter), owners, storage.Physical);
        await using var committers = new ReplicaGroupCommitters([], "n1", owners, TimeProvider.System);
        var snapshots = ISnapshotReadinessStatus.Mock(MockBehavior.Strict);
        var entries = new ReplicaGroupEntries(storage.Physical, owners);
        var pressure = IJournalCoordinator.Mock(MockBehavior.Strict);
        var busy = pendingWipe;
        _ = pressure.AtHighWater.Returns(() => busy);
        _ = pressure.WaitForStartupAsync(Arg.Any<CancellationToken>()).ReturnsAsync(static _ => ValueTask.CompletedTask);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var local = pendingWipe ? storage.Cache : PauseReplicaApply(storage, ("cache", key), (entered, release));
        var old = new ReplicaStateSink(appliers, committers, local, entries, pressure.Object, snapshots.Object);
        var current = new ReplicaStateSink(appliers, committers, storage.Cache, entries, journal.Journal, snapshots.Object);
        _ = await Assert.That(await old.EnterAsync(source, token)).IsTrue();
        _ = await Assert.That(await current.EnterAsync(target, token)).IsTrue();
        try
        {
            if (pendingWipe)
            {
                await storage.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", key), Entry("obsolete"), null, (true, null), token);
                _ = await Assert.That(await old.WipeStepAsync(source, 10, token)).IsEqualTo(ReplicaWipeStep.JournalBusy);
                busy = false;
                await RetryPendingWipeAsync((old, source), (current, target), owners, (storage, key), token);
            }
            else
            {
                await OverlapWriteAsync((old, source), (current, target), owners, (storage, key), (entered, release), token);
            }
        }
        finally
        {
            _ = release.TrySetResult();
            old.Leave(source);
            current.Leave(target);
        }
    }

    private static async Task RetryPendingWipeAsync(
        (ReplicaStateSink Sink, string Group) source,
        (ReplicaStateSink Sink, string Group) target,
        ReceiverView owners,
        (FusedWriteHarness Storage, string Key) data,
        CancellationToken token)
    {
        _ = await PublishAsync(owners, target.Sink);
        _ = await Assert.That(await target.Sink.WipeStepAsync(target.Group, 10, token)).IsEqualTo(ReplicaWipeStep.Done);
        ReplicaStateEntry[] image = [new("cache", Encoding.UTF8.GetBytes(data.Key), ReplicaCacheApplier.EncodeEntry(Entry("replacement")), 0)];
        _ = await Assert.That(await target.Sink.WriteAsync(target.Group, image, token)).IsEqualTo(1);
        _ = await Assert.That(await source.Sink.WipeStepAsync(source.Group, 10, token)).IsEqualTo(ReplicaWipeStep.Done);
        var entry = data.Storage.Physical.GetEntry(new CacheKey("cache", data.Key), token);
        _ = await Assert.That(Encoding.UTF8.GetString(entry!.Value.Memory.Span)).IsEqualTo("replacement");
    }

    private static async Task OverlapWriteAsync(
        (ReplicaStateSink Sink, string Group) source,
        (ReplicaStateSink Sink, string Group) target,
        ReceiverView owners,
        (FusedWriteHarness Storage, string Key) data,
        (TaskCompletionSource Entered, TaskCompletionSource Release) gate,
        CancellationToken token)
    {
        _ = await Assert.That(await source.Sink.WipeStepAsync(source.Group, 10, token)).IsEqualTo(ReplicaWipeStep.Done);
        ReplicaStateEntry[] image = [new("cache", Encoding.UTF8.GetBytes(data.Key), ReplicaCacheApplier.EncodeEntry(Entry("obsolete")), 0)];
        var write = source.Sink.WriteAsync(source.Group, image, token).AsTask();
        await gate.Entered.Task.WaitAsync(Bound, TimeProvider.System, token);
        _ = await PublishAsync(owners, target.Sink);
        var wipe = target.Sink.WipeStepAsync(target.Group, 10, token).AsTask();
        var early = wipe.IsCompleted;
        _ = gate.Release.TrySetResult();
        _ = await Assert.That(await write.WaitAsync(Bound, TimeProvider.System, token)).IsEqualTo(1);
        _ = await Assert.That(await wipe.WaitAsync(Bound, TimeProvider.System, token)).IsEqualTo(ReplicaWipeStep.Done);
        _ = await Assert.That(early).IsFalse();
        _ = await Assert.That(data.Storage.Physical.GetEntry(new CacheKey("cache", data.Key), token)).IsNull();
    }

    private static async Task<GroupSnapshot> PublishAsync(ReceiverView owners, ReplicaStateSink sink)
    {
        var image = owners.Image();
        _ = await Assert.That(sink.ValidatesData(in image)).IsFalse();
        owners.Publish();
        _ = await Assert.That(sink.ValidatesData(in image)).IsTrue();
        return image;
    }

    private static IRequestCache<StoredValue> PauseReplicaApply(
        FusedWriteHarness storage,
        (string Namespace, string Key) key,
        (TaskCompletionSource Entered, TaskCompletionSource Release) gate)
    {
        var paused = IRequestCache<StoredValue>.Mock(MockBehavior.Strict);
        _ = paused.SetEntryAsync(Arg.Any<string>(), new CacheKey(key.Namespace, key.Key), Arg.Any<NodeCacheEntry<StoredValue>>(), Arg.Any<int?>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
            .ReturnsAsync(async (operationId, actualKey, entry, length, stopping, request) =>
            {
                _ = await Assert.That(request).IsNull();
                _ = gate.Entered.TrySetResult();
                await gate.Release.Task.WaitAsync(stopping);
                await storage.Cache.SetEntryAsync(operationId, actualKey, entry, length, (true, null), stopping);
            });
        return paused.Object;
    }

    private static async Task SeedSourceAsync(FollowerLog log, string ns, string key, CancellationToken token)
    {
        var factory = new ReplicaMutationFactory(new StubCache(), "n1", 1, TimeProvider.System, NullLogger.Instance);
        var put = factory.PrepareSet(NewOperationId(), ns, key, Entry("obsolete-source"), 1);
        FollowerLogEntry[] entries = [new(1, 1, put.CanonicalPayload)];
        var added = await log.AppendAsync(new FollowerLogAppendRequest("n1", 1, 0, 0, 0, entries), token);
        _ = await Assert.That(added.Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(1, token)).Success).IsTrue();
    }

    private sealed class ReceiverView : INodeLocator, ISlotEpochAuthority
    {
        private readonly HandoffInterval _intent;
        private readonly CatalogTransferDecision _decision = new(new(2, 1), new(3, 1), ReplicaTargetStageDigest.Empty);
        private CatalogCheckpoint _catalog;

        internal ReceiverView(HandoffInterval intent)
        {
            _intent = intent;
            var slots = new CatalogSlotMap(1, [new CatalogSlotRange(0, RedisHashSlot.Count, intent.Source, intent.Epoch)]);
            var batch = new CatalogTransferBatch(intent.AttemptIndex, intent.Upper, _decision, 4);
            var claim = new CatalogTransferClaim(intent.Slot, intent.Source, intent.Target, intent.Epoch, intent.ClaimIndex, Batch: batch);
            _catalog = new CatalogCheckpoint(Guid.NewGuid(), 4, slots, null) { Transfers = [claim] };
        }

        public string GetOwner(string cacheName, string key)
        {
            var claim = Volatile.Read(ref _catalog).Transfers[0];
            return (claim.RoutesToTarget(cacheName, key) ? claim.Target : claim.Source).ToString("N");
        }

        public bool HasPublishedActivation(HandoffInterval intent, ulong decisionIndex) =>
            CatalogOwnerLocator.CoversActivation(Volatile.Read(ref _catalog), intent, decisionIndex);

        public bool IsPublishedSource(Guid source, ulong index, string cache, string key) =>
            CatalogOwnerLocator.CoversSourceEffect(Volatile.Read(ref _catalog), source, index, cache, key);

        public bool? IsSourceAssignedLocally(Guid source, ulong decisionIndex) => false;

        public bool? CanApplyActivation(HandoffInterval intent, ulong decisionIndex, string cache, string key) => throw new NotSupportedException();

        public bool ServesAfter(string group, string cache, string key, int slot, ulong epoch) => false;

        internal void Publish()
        {
            var claim = _catalog.Transfers[0];
            var activated = claim.Batch! with { PublishedActivation = new(4, 1), PublicationIndex = 5 };
            Volatile.Write(ref _catalog, _catalog with { Revision = 5, Transfers = [claim with { Batch = activated }] });
        }

        internal GroupSnapshot Image()
        {
            var stage = new ReplicaTargetStageState(_intent, _decision.Freeze, 0, new(4, 1), 0, _decision.ManifestDigest, _decision.Ready, ActivationDecisionIndex: 4);
            var stages = ImmutableSortedDictionary<int, ReplicaTargetStageState>.Empty.Add(_intent.Slot, stage);
            return new GroupSnapshot(_intent.Target.ToString("N"), default, 1, 1, 5, 5, [], DateTime.UnixEpoch)
            {
                TargetStageImage = ReplicaTargetStageCheckpoint.Pack(stages),
            };
        }
    }
}
