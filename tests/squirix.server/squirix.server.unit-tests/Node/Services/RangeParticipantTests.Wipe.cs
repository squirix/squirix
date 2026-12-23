using System;
using System.Diagnostics.Metrics;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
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
        var source = Source.StorageId;
        var target = Target.StorageId;
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var storage = new FusedWriteHarness(directory, journal);
        await using var writer = Registry(Path.Join(directory, "source"));
        var log = await OpenAsync(writer, Source, token);
        await SeedAsync(log, Source, token);
        var owners = new ReceiverView(storage);
        var (entered, release) = Wipe.Signals();
        var paused = PauseReplicaApply(storage, (ns, key), (entered, release));

        owners.Track(ns, key, token);
        await using var registry = Wipe.CreateRegistry(directory, source, target);
        using var meter = new Meter("replay-and-wipe");
        var appliers = new ReplicaGroupAppliers(
            registry, paused, "n1", NullLogger<ReplicaGroupAppliers>.Instance, new ReplicationMetrics(meter), owners, (owners.Read, owners.Payload, null));
        await using var committers = new ReplicaGroupCommitters([], "n1", owners, TimeProvider.System);
        var snapshots = ISnapshotReadinessStatus.Mock(MockBehavior.Strict);
        _ = snapshots.HasFatalFailure.Returns(false);
        var sink = new ReplicaStateSink(
            appliers, committers, storage.Cache, owners.Entries, journal.Journal, snapshots.Object);

        await Wipe.CommitObsoleteAsync(log, owners, storage, registry, (ns, key), token);
        _ = await Assert.That(await sink.EnterAsync(target, token)).IsTrue();

        try
        {
            var replay = appliers.For(source).CatchUpAsync(log, 1, 2, token);
            await entered.Task.WaitAsync(Bound, TimeProvider.System, token);
            var image = await owners.PublishAsync(sink, token);
            var wipe = sink.WipeStepAsync(target, 10, token).AsTask();
            var wipedWhilePaused = wipe.IsCompleted;
            _ = release.TrySetResult();
            await replay.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(await wipe.WaitAsync(Bound, TimeProvider.System, token)).IsEqualTo(ReplicaWipeStep.Done);
            _ = await sink.SealAsync(target, token);
            _ = await Assert.That(sink.ValidatesRange(in image)).IsTrue();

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
        var source = Source.StorageId;
        var target = Target.StorageId;
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var storage = new FusedWriteHarness(directory, journal);
        var owners = new ReceiverView(storage);
        await using var registry = Wipe.CreateRegistry(directory, source, target);
        using var meter = new Meter("overlapping-installs");
        var appliers = new ReplicaGroupAppliers(
            registry, storage.Cache, "n1", NullLogger<ReplicaGroupAppliers>.Instance, new ReplicationMetrics(meter), owners, (owners.Read, owners.Payload, null));
        await using var committers = new ReplicaGroupCommitters([], "n1", owners, TimeProvider.System);
        var snapshots = ISnapshotReadinessStatus.Mock(MockBehavior.Strict);
        var pressure = IJournalCoordinator.Mock(MockBehavior.Strict);
        var busy = pendingWipe;
        _ = pressure.AtHighWater.Returns(() => busy);
        _ = pressure.WaitForStartupAsync(Arg.Any<CancellationToken>()).ReturnsAsync(static _ => ValueTask.CompletedTask);
        var (entered, release) = Wipe.Signals();
        var local = pendingWipe ? storage.Cache : PauseReplicaApply(storage, ("cache", key), (entered, release));
        var old = new ReplicaStateSink(appliers, committers, local, owners.Entries, pressure.Object, snapshots.Object);
        var current = new ReplicaStateSink(appliers, committers, storage.Cache, owners.Entries, journal.Journal, snapshots.Object);
        var original = ReceiverView.SourceSnapshot();
        var address = new CacheKey("cache", key);
        _ = await Assert.That(await old.EnterAsync(source, token)).IsTrue();
        try
        {
            _ = await Assert.That(old.ValidatesRange(in original)).IsTrue();
            _ = await Assert.That(await old.PrepareRangeAsync(source, token)).IsTrue();
            var obsolete = Entry("obsolete").WithReplicaOrigin(new ReplicaEntryOrigin(Source.GroupId, 1));
            if (pendingWipe)
            {
                owners.Track("cache", key, token);
                await storage.Cache.SetEntryAsync(NewOperationId(), address, obsolete, null, (true, null), token);
                _ = await Assert.That(await old.WipeStepAsync(source, 10, token)).IsEqualTo(ReplicaWipeStep.JournalBusy);
                busy = false;
                owners.Publish();
                _ = await Assert.That(await current.EnterAsync(target, token)).IsFalse();
            }
            else
            {
                await Wipe.PublishWhileWritingAsync((old, current), owners, key, obsolete, (entered, release), token);
            }

            _ = await Assert.That(old.ValidatesRange(in original)).IsFalse();
            _ = await Assert.That(await old.PrepareRangeAsync(source, token)).IsFalse();
        }
        finally
        {
            _ = release.TrySetResult();
            old.Leave(source);
        }

        await Wipe.CompleteWipeAsync((old, current), owners, storage, (address, original), pendingWipe, token);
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

    internal sealed class ReceiverView : INodeLocator
    {
        private static readonly HandoffLogPosition Fence = new(3, 2);
        private static readonly RangeTransferRecord Seal = new(
            Identity,
            new(2, 2),
            RangeTransferStep.Seal,
            Fence,
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new(2, 2));

        private static readonly RangeTransferRecord Activation = Seal with
        {
            Step = RangeTransferStep.Activate,
            Position = new(3, 2),
            Decision = new(8, 3),
        };

        private static readonly RangeTransferRecord Publication = Activation with
        {
            Step = RangeTransferStep.Publish,
            Position = new(4, 2),
            Publication = new(10, 3),
        };

        private readonly CatalogGroupDirectory _groups = BarrierGroups();
        private readonly NodeCache<SlotValue> _inventory;

        private CatalogCheckpoint _catalog = Catalog(new RangeDecision(Change, 6));

        internal ReceiverView(FusedWriteHarness storage)
        {
            _inventory = new NodeCache<SlotValue>(storage.Clock, null, (null, true));
            Entries = new ReplicaGroupEntries(storage.Physical, this, _inventory.RangeKeys(), storage.Physical.RawReader);
            Payload = new RangeTransferPayload(_inventory.RangeKeys(), storage.Physical.RawReader, storage.Cache);
        }

        internal ReplicaGroupEntries Entries { get; }

        internal RangeTransferPayload Payload { get; }

        public string GetOwner(string cacheName, string key) => Read().Ranges!.Routes[0].Owner.ToString("N");

        internal static GroupSnapshot SourceSnapshot() => Snapshot(Image(Source));

        internal void Track(string cache, string key, CancellationToken token) =>
            _inventory.Set(new SlotKey(cache, key), new SlotEntry<SlotValue>(SlotValue.FromText("tracked")), token);

        internal CatalogCheckpoint Read() => Volatile.Read(ref _catalog) with { Groups = _groups };

        internal void Publish() => Volatile.Write(ref _catalog, Catalog(new RangeDecision(
            Change,
            6,
            Fence,
            Seal.Position,
            Seal.Digest,
            8,
            false,
            Activation.Position,
            10,
            DecisionTerm: 3,
            PublicationTerm: 3)));

        internal async Task<GroupSnapshot> PublishAsync(ReplicaStateSink sink, CancellationToken token)
        {
            var snapshot = TargetSnapshot();
            _ = await Assert.That(sink.ValidatesRange(in snapshot)).IsFalse();
            Publish();
            _ = await Assert.That(sink.ValidatesRange(in snapshot)).IsTrue();
            _ = await Assert.That(await sink.PrepareRangeAsync(Target.StorageId, token)).IsTrue();
            return snapshot;
        }

        internal GroupSnapshot TargetSnapshot() => Snapshot(Image(Target) with
        {
            Owned = [Child],
            Applied = new(5, 2),
            Floors = [new(0, Child.End, -1)],
            History = [Seal.Encode(), Activation.Encode(), Publication.Encode()],
        });

        private static GroupSnapshot Snapshot(RangeGroupImage image) =>
            new(image.Group.ToString("N"), default, 1, image.Applied.Term, image.Applied.Index, image.Applied.Index, [], DateTime.UnixEpoch)
            {
                VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
                RangeImage = image.Pack(),
            };
    }

    private static class Wipe
    {
        internal static (TaskCompletionSource Entered, TaskCompletionSource Release) Signals() =>
            (new(TaskCreationOptions.RunContinuationsAsynchronously), new(TaskCreationOptions.RunContinuationsAsynchronously));

        internal static async Task CommitObsoleteAsync(
            IFollowerLog log,
            ReceiverView owners,
            FusedWriteHarness storage,
            ReplicaGroupRegistry registry,
            (string Namespace, string Key) address,
            CancellationToken token)
        {
            var (ns, key) = address;
            var participant = new RangeParticipant(ClusterId, Source.GroupId, owners.Read, owners.Payload, static (_, _) => throw new InvalidOperationException());
            _ = await participant.RestoreAsync(log, 1, token);
            var factory = new ReplicaMutationFactory(storage.Cache, Source.StorageId, 2, TimeProvider.System, NullLogger.Instance)
            {
                EntryPolicy = registry.EntryPolicy,
                RangeWriter = participant,
            };
            var put = factory.PrepareSet(Guid.CreateVersion7().ToString("N"), ns, key, Entry("obsolete-source"), 2);
            var request = new FollowerLogAppendRequest("b", 2, 1, 1, 1, new[] { new FollowerLogEntry(2, 2, put.CanonicalPayload) });
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
            _ = await Assert.That((await log.AdvanceCommitAsync(2, token)).Success).IsTrue();
        }

        internal static async Task CompleteWipeAsync(
            (ReplicaStateSink Old, ReplicaStateSink Current) sinks,
            ReceiverView owners,
            FusedWriteHarness storage,
            (CacheKey Address, GroupSnapshot Original) snapshot,
            bool pendingWipe,
            CancellationToken token)
        {
            var (old, current) = sinks;
            var (address, original) = snapshot;
            var source = Source.StorageId;
            var target = Target.StorageId;
            _ = await Assert.That(await current.EnterAsync(target, token)).IsTrue();
            try
            {
                var baseline = owners.TargetSnapshot();
                _ = await Assert.That(current.ValidatesRange(in baseline)).IsTrue();
                _ = await Assert.That(await current.PrepareRangeAsync(target, token)).IsTrue();
                _ = await Assert.That(await current.WipeStepAsync(target, 10, token)).IsEqualTo(ReplicaWipeStep.Done);
                _ = await Assert.That(storage.Physical.GetEntry(address, token)).IsNull();
                if (pendingWipe)
                {
                    var replacement = Entry("replacement").WithReplicaOrigin(new ReplicaEntryOrigin(Target.GroupId, 5));
                    ReplicaStateEntry[] image = [new("cache", Encoding.UTF8.GetBytes(address.Key), ReplicaCacheApplier.EncodeEntry(replacement), 0)];
                    _ = await Assert.That(await current.WriteAsync(target, image, token)).IsEqualTo(1);
                }

                _ = await current.SealAsync(target, token);
            }
            finally
            {
                current.Leave(target);
            }

            // A retry after releasing the host reservation cannot resume the old cursor.
            _ = await Assert.That(await old.EnterAsync(source, token)).IsTrue();
            try
            {
                _ = await Assert.That(old.ValidatesRange(in original)).IsFalse();
                _ = await Assert.That(await old.PrepareRangeAsync(source, token)).IsFalse();
                var final = storage.Physical.GetEntry(address, token);
                _ = await Assert.That(final == null ? null : Encoding.UTF8.GetString(final.Value.Memory.Span))
                    .IsEqualTo(pendingWipe ? "replacement" : null);
            }
            finally
            {
                old.Leave(source);
            }
        }

        internal static async Task PublishWhileWritingAsync(
            (ReplicaStateSink Old, ReplicaStateSink Current) sinks,
            ReceiverView owners,
            string key,
            NodeCacheEntry<StoredValue> obsolete,
            (TaskCompletionSource Entered, TaskCompletionSource Release) signals,
            CancellationToken token)
        {
            var (old, current) = sinks;
            var (entered, release) = signals;
            var source = Source.StorageId;
            var target = Target.StorageId;
            _ = await Assert.That(await old.WipeStepAsync(source, 10, token)).IsEqualTo(ReplicaWipeStep.Done);
            owners.Track("cache", key, token);
            ReplicaStateEntry[] image = [new("cache", Encoding.UTF8.GetBytes(key), ReplicaCacheApplier.EncodeEntry(obsolete), 0)];
            var write = old.WriteAsync(source, image, token).AsTask();
            await entered.Task.WaitAsync(Bound, TimeProvider.System, token);
            owners.Publish();
            _ = await Assert.That(await current.EnterAsync(target, token)).IsFalse();
            _ = await Assert.That(write.IsCompleted).IsFalse();
            _ = release.TrySetResult();
            _ = await Assert.That(await write.WaitAsync(Bound, TimeProvider.System, token)).IsEqualTo(1);
        }

        internal static ReplicaGroupRegistry CreateRegistry(string directory, string source, string target)
        {
            return new ReplicaGroupRegistry(
                Path.Join(directory, "groups"), [source, target], 3, new byte[] { 1 }, 1, NullLoggerFactory.Instance, new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
            {
                ElectionClock = TimeProvider.System,
                EntryPolicy = new ReplicaEntryPolicy(ClusterId, true, 3),
            };
        }
    }
}
