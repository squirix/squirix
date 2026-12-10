using System;
using System.Diagnostics.Metrics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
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

        var own = source;
        var owners = INodeLocator.Mock(MockBehavior.Strict);
        _ = owners.GetOwner(ns, key).Returns(() => Volatile.Read(ref own));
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
            registry, paused, "n1", NullLogger<ReplicaGroupAppliers>.Instance, new ReplicationMetrics(meter), owners.Object, storage.Physical);
        await using var committers = new ReplicaGroupCommitters([], "n1", owners.Object, TimeProvider.System);
        var snapshots = ISnapshotReadinessStatus.Mock(MockBehavior.Strict);
        _ = snapshots.HasFatalFailure.Returns(false);
        var sink = new ReplicaStateSink(
            appliers, committers, storage.Cache, new ReplicaGroupEntries(storage.Physical, owners.Object), journal.Journal, snapshots.Object);

        await SeedSourceAsync(log, ns, key, token);
        _ = await Assert.That(await sink.EnterAsync(target, token)).IsTrue();

        try
        {
            var replay = appliers.For(source).CatchUpAsync(log, 0, 1, token);
            await entered.Task.WaitAsync(Bound, TimeProvider.System, token);
            Volatile.Write(ref own, target);
            var wipe = sink.WipeStepAsync(target, 10, token).AsTask();
            var wipedWhilePaused = wipe.IsCompletedSuccessfully;
            _ = release.TrySetResult();
            await replay.WaitAsync(Bound, TimeProvider.System, token);
            _ = await Assert.That(await wipe.WaitAsync(Bound, TimeProvider.System, token)).IsEqualTo(ReplicaWipeStep.Done);
            _ = await sink.SealAsync(target, token);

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

    private static ILogicalNamespacedCache<StoredValue> PauseReplicaApply(
        FusedWriteHarness storage,
        (string Namespace, string Key) key,
        (TaskCompletionSource Entered, TaskCompletionSource Release) gate)
    {
        var paused = ILogicalNamespacedCache<StoredValue>.Mock(MockBehavior.Strict);
        _ = paused.SetEntryAsync(Arg.Any<string>(), key.Namespace, key.Key, Arg.Any<NodeCacheEntry<StoredValue>>(), Arg.Any<int?>(), Arg.Any<CancellationToken>())
            .ReturnsAsync(async (operationId, cacheName, actualKey, entry, length, stopping) =>
            {
                _ = gate.Entered.TrySetResult();
                await gate.Release.Task.WaitAsync(stopping);
                await storage.Cache.SetEntryAsync(operationId, cacheName, actualKey, entry, length, (true, null), stopping);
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
}
