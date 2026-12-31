using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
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
using static Squirix.Server.UnitTests.Node.Services.OwnedLogTestKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>
/// The gated compaction step of an RF=3 group owner: it compacts only a committed, applied log that every follower durably holds, or past
/// the retention limit every ready follower, and a write arriving meanwhile appends after the compacted log.
/// </summary>
public sealed class OwnedLogCompactionTests : ServerUnitTestBase
{
    private static readonly ReplicaLogCompactionPolicy AnyEntry = new(long.MaxValue, 1);
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(10);

    /// <summary>A log below both thresholds is left alone without taking the commit gate.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task BelowThresholdKeepsLog(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction-threshold");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());
        await WriteAsync(committer, 2, cancellationToken);

        var outcome = await committer.CompactOwnedLogAsync(new ReplicaLogCompactionPolicy(long.MaxValue, 3), Durable(), cancellationToken);

        _ = await Assert.That(outcome).IsEqualTo(ReplicaLogCompactionOutcome.BelowThreshold);
        _ = await Assert.That((await OwnedLog(registry).GetRetentionAsync(cancellationToken)).RetainedEntries).IsEqualTo(2);
    }

    /// <summary>A follower whose append failed is taken out of the quorum, and its slot keeps the log as not ready.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DownFollowerKeepsLog(CancellationToken cancellationToken)
    {
        var gateway = new ScriptedGateway();
        using var dir = new TempDirectory("squirix-owned-compaction-down");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, gateway);
        await WriteAsync(committer, 1, cancellationToken);
        gateway.Set("n3", FollowerMode.Down);
        await WriteAsync(committer, 1, cancellationToken);
        _ = await committer.Probe.Repairs.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(await committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.FollowerNotReady);
        await AssertNotCompactedAsync(registry, cancellationToken);
    }

    /// <summary>
    /// Past the retention limit a follower that is down no longer keeps the log: the leader compacts without it and reports it left behind,
    /// for a state transfer to repair it when it returns.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DownFollowerPastLimitIsLeftBehind(CancellationToken cancellationToken)
    {
        var gateway = new ScriptedGateway();
        using var dir = new TempDirectory("squirix-owned-compaction-past-limit");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, gateway);
        await WriteAsync(committer, 1, cancellationToken);
        gateway.Set("n3", FollowerMode.Down);
        await WriteAsync(committer, 1, cancellationToken);
        _ = await committer.Probe.Repairs.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        var before = await OwnedLog(registry).GetRetentionAsync(cancellationToken);
        _ = await Assert.That(await committer.CompactOwnedLogAsync(PastLimit, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.CompactedPastFollower);
        _ = await Assert.That(await OwnedLog(registry).GetRetentionAsync(cancellationToken))
                        .IsEqualTo(new FollowerLogRetention(before.LogBytes, 0, 0, 2UL) { CompactionBytes = HeaderLength() });
    }

    /// <summary>The first compaction retains the entire WAL and keeps its last term from the snapshot baseline.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FirstCompactionRetainsFullWal(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());
        await WriteAsync(committer, 3, cancellationToken);
        var before = await OwnedLog(registry).GetRetentionAsync(cancellationToken);

        _ = await Assert.That(await committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.Compacted);

        var log = OwnedLog(registry);
        var status = await log.GetStatusAsync(cancellationToken);
        _ = await Assert.That(await log.GetRetentionAsync(cancellationToken)).IsEqualTo(new FollowerLogRetention(before.LogBytes, 0, 0, 3UL) { CompactionBytes = HeaderLength() });
        _ = await Assert.That((status.LastLogIndex, status.LastLogTerm, status.CommitIndex, status.LastAppliedIndex)).IsEqualTo((3UL, 1UL, 3UL, 3UL));
        _ = await Assert.That(await log.GetTermAtAsync(3UL, cancellationToken)).IsEqualTo(1UL);
    }

    /// <summary>A ready follower that has not acknowledged every committed entry keeps the log.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FollowerBehindKeepsLog(CancellationToken cancellationToken)
    {
        var gateway = new ScriptedGateway();
        using var dir = new TempDirectory("squirix-owned-compaction-behind");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, gateway);
        await WriteAsync(committer, 1, cancellationToken);
        gateway.Set("n3", FollowerMode.Silent);
        await WriteAsync(committer, 1, cancellationToken);

        _ = await Assert.That(await committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.FollowerBehind);
        await AssertNotCompactedAsync(registry, cancellationToken);
        _ = await Assert.That(registry.EligibilityFor("n1").StateFor(FollowerSlot)).IsEqualTo(ReplicaParticipantState.Ready);
    }

    /// <summary>A follower slot that is not verified ready keeps the log: the leader cannot tell which entries that follower still needs.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FollowerNotReadyKeepsLog(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction-not-ready");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());
        await WriteAsync(committer, 2, cancellationToken);
        _ = registry.EligibilityFor("n1").TryMarkCatchingUp(2, default);

        _ = await Assert.That(await committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.FollowerNotReady);
        await AssertNotCompactedAsync(registry, cancellationToken);
    }

    /// <summary>A restarted owner whose commit coordinator has not started yet does not compact.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NotStartedIsNotReady(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction-not-started");
        await SeedAsync(dir, cancellationToken);
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());

        _ = await Assert.That(await committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.NotReady);
        await AssertNotCompactedAsync(registry, cancellationToken);
    }

    /// <summary>A snapshot past the maximum snapshot size keeps the log, and readiness stays untouched.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task OversizedSnapshotKeepsLog(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction-oversized");
        await using var registry = await OpenRegistryAsync(
            dir,
            new FollowerLogOptions { ShutdownTimeProvider = TimeProvider.System, TimeProvider = TimeProvider.System, MaxSnapshotBytes = 64 },
            cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());
        await WriteAsync(committer, 1, cancellationToken);

        _ = await Assert.That(await committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.SnapshotTooLarge);
        await AssertNotCompactedAsync(registry, cancellationToken);
    }

    /// <summary>A committed entry whose memory apply failed keeps the log.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PendingApplyKeepsLog(CancellationToken cancellationToken)
    {
        var cache = IRequestCache<StoredValue>.Mock(MockBehavior.Strict);
        _ = cache.SetEntryAsync(Arg.Any<string>(), Arg.Any<CacheKey>(), Arg.Any<NodeCacheEntry<StoredValue>>(), Arg.Any<CancellationToken>(), Arg.Any<ICacheRequestContext?>())
                 .ReturnsAsync(static (_, _, _, _, _) => ValueTask.FromException(new IOException("memory apply failed")));
        using var dir = new TempDirectory("squirix-owned-compaction-pending");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway(), cache.Object, NullLogger<ReplicaGroupCommitter>.Instance);
        var unknown = await NodeAsyncAssert.ThrowsAsync<SquirixException>(
            committer.CommitSetAsync(NewOperationId(), "cache", "k1", Entry("k1"), cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        var outcome = await committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken);

        _ = await Assert.That(unknown.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);
        _ = await Assert.That(outcome).IsEqualTo(ReplicaLogCompactionOutcome.PendingApply);
        await AssertNotCompactedAsync(registry, cancellationToken);
    }

    /// <summary>Past the retention limit, with every follower ready and holding the log, the compaction is an ordinary one.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReadyFollowersPastLimitCompact(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction-ready-limit");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());
        await WriteAsync(committer, 2, cancellationToken);

        _ = await Assert.That(await committer.CompactOwnedLogAsync(PastLimit, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.Compacted);
    }

    /// <summary>Below the retention limit a follower that is not ready keeps the log; one byte later it no longer does.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RetentionLimitIsTheLogSize(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction-limit");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());
        await WriteAsync(committer, 2, cancellationToken);
        _ = registry.EligibilityFor("n1").TryMarkCatchingUp(2, default);
        var size = (await OwnedLog(registry).GetRetentionAsync(cancellationToken)).LogBytes;

        var below = await committer.CompactOwnedLogAsync(new ReplicaLogCompactionPolicy(long.MaxValue, 1, size + 1), Durable(), cancellationToken);
        var at = await committer.CompactOwnedLogAsync(new ReplicaLogCompactionPolicy(long.MaxValue, 1, size), Durable(), cancellationToken);

        _ = await Assert.That((below, at)).IsEqualTo((ReplicaLogCompactionOutcome.FollowerNotReady, ReplicaLogCompactionOutcome.CompactedPastFollower));
    }

    /// <summary>
    /// An entry appended locally but not committed keeps the log, even with every follower verified at the commit index: the followers may
    /// still need it.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UncommittedTailKeepsLog(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction-tail");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());
        await WriteAsync(committer, 1, cancellationToken);
        await AppendTailAsync(registry, 1, new StubCache(), "t1", null, cancellationToken);
        var status = await OwnedLog(registry).GetStatusAsync(cancellationToken);
        _ = await Assert.That((status.LastLogIndex, status.CommitIndex)).IsEqualTo((2UL, 1UL));
        _ = await Assert.That(registry.EligibilityFor("n1").AllCanCountInWriteQuorum()).IsTrue();

        _ = await Assert.That(await committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.UncommittedTail);
        await AssertNotCompactedAsync(registry, cancellationToken);
    }

    /// <summary>A committed entry whose idempotency outcome is still unresolved keeps the log, and readiness stays untouched.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UnresolvedOutcomeKeepsLog(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction-unresolved");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());
        await WriteAsync(committer, 2, cancellationToken);
        _ = OwnedLog(registry).Idempotency.Reserve("client", "in-flight", [1], GroupRecordKind.UserMutation, 1UL, 1UL, GroupReserveKit.Unlogged);

        _ = await Assert.That(await committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.UnresolvedOutcome);
        await AssertNotCompactedAsync(registry, cancellationToken);
    }

    /// <summary>Writes can reach a quorum while the captured snapshot file is being prepared.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WriteDuringSnapshotPreparation(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-owned-compaction-background");
        using var release = new ManualResetEventSlim(false);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var publishingCalls = 0;
        var hooks = IFollowerLogFaultHooks.Mock(MockBehavior.Strict);
        _ = hooks.OnFrameWritten();
        _ = hooks.OnFramesScheduling();
        _ = hooks.OnCommitAdvanced();
        _ = hooks.OnBeforeMemoryApply();
        _ = hooks.OnFlushed();
        _ = hooks.OnMetaPublishing();
        _ = hooks.OnSnapshotPublishing().Callback(() =>
        {
            if (Interlocked.Increment(ref publishingCalls) != 1)
                return;

            _ = entered.TrySetResult();
            if (!release.Wait(Bound, cancellationToken))
                throw new TimeoutException("Snapshot preparation was not released.");
        });
        var options = new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System, FaultHooks = hooks.Object };
        await using var registry = await OpenRegistryAsync(dir, options, cancellationToken);
        await using var committer = CreateCommitter(registry, new ScriptedGateway());
        await WriteAsync(committer, 2, cancellationToken);

        var compaction = Task.Run(() => committer.CompactOwnedLogAsync(AnyEntry, Durable(), cancellationToken), cancellationToken);
        try
        {
            await entered.Task.WaitAsync(Bound, TimeProvider.System, cancellationToken);
            await committer.CommitSetAsync(NewOperationId(), "cache", "after-capture", Entry("after-capture"), cancellationToken)
                           .WaitAsync(Bound, TimeProvider.System, cancellationToken);
            _ = await Assert.That(compaction.IsCompleted).IsFalse();
            var status = await OwnedLog(registry).GetStatusAsync(cancellationToken);
            _ = await Assert.That(status.CommitIndex).IsEqualTo(3UL);
        }
        finally
        {
            release.Set();
            _ = await Assert.That(await compaction.WaitAsync(Bound, TimeProvider.System, cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.Compacted);
        }

        var retention = await OwnedLog(registry).GetRetentionAsync(cancellationToken);
        _ = await Assert.That(retention.SnapshotIndex).IsEqualTo(2UL);
    }

    /// <summary>
    /// A write arriving while the step holds the commit gate waits for it, then appends right after the compacted log, with the
    /// snapshot baseline as its predecessor.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WriteWaitsForCompaction(CancellationToken cancellationToken)
    {
        var gateway = new ScriptedGateway();
        using var dir = new TempDirectory("squirix-owned-compaction-concurrent");
        await using var registry = await OpenRegistryAsync(dir, cancellationToken);
        await using var committer = CreateCommitter(registry, gateway);
        await WriteAsync(committer, 2, cancellationToken);
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var durability = IJournalDurabilityCoordinator.Mock(MockBehavior.Strict);
        _ = durability.AwaitDurabilityCommitAsync(Arg.Any<CancellationToken>()).ReturnsAsync(async token =>
        {
            _ = entered.TrySetResult();
            await release.Task.WaitAsync(Bound, TimeProvider.System, token).ConfigureAwait(false);
        });

        var compaction = committer.CompactOwnedLogAsync(AnyEntry, durability.Object, cancellationToken);
        await entered.Task.WaitAsync(Bound, TimeProvider.System, cancellationToken);
        var write = committer.CommitSetAsync(NewOperationId(), "cache", "k3", Entry("k3"), cancellationToken);
        var duringStep = await OwnedLog(registry).GetStatusAsync(cancellationToken);
        _ = await Assert.That(write.IsCompleted).IsFalse().Because("The write must wait for the compaction step to release the commit gate.");

        release.SetResult();
        _ = await Assert.That(await compaction.WaitAsync(Bound, TimeProvider.System, cancellationToken)).IsEqualTo(ReplicaLogCompactionOutcome.Compacted);
        await write.WaitAsync(Bound, TimeProvider.System, cancellationToken);

        var log = OwnedLog(registry);
        var status = await log.GetStatusAsync(cancellationToken);
        _ = await Assert.That(duringStep.LastLogIndex).IsEqualTo(2UL);
        _ = await Assert.That((status.LastLogIndex, status.CommitIndex)).IsEqualTo((3UL, 3UL));
        _ = await Assert.That((await log.GetRetentionAsync(cancellationToken)).SnapshotIndex).IsEqualTo(2UL);
        _ = await Assert.That(await log.GetTermAtAsync(2UL, cancellationToken)).IsEqualTo(1UL);
        _ = await Assert.That(gateway.Appends).Contains(("n2", 2UL, 1));
    }
}
