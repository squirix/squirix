using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaTargetStageTests;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Guards a shared cache against activation ahead of the durable source freeze.</summary>
public sealed class ReplicaActivationBarrierTests
{
    private const string Key = "ack{barrier}";

    /// <summary>A failed source barrier leaves the committed activation pending and safe to retry.</summary>
    /// <param name="cancel">Cancel the barrier instead of reporting a storage error.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RetryAfterSourceBarrierFailure(bool cancel, CancellationToken token)
    {
        using var directory = new TempDirectory("activation-barrier");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var harness = new FusedWriteHarness(directory, journal);
        var origin = new ReplicaEntryOrigin(Source, FrozenAt.Index - 1);
        await harness.Cache.SetEntryAsync(NewOperationId(), new CacheKey("cache", Key), Entry("source").WithReplicaOrigin(in origin), null, (true, null), token);
        await using var log = Open(directory, TimeProvider.System);
        var intent = Intent with { Slot = RedisHashSlot.GetSlot(Key) };
        await StageAsync(log, intent, FrozenAt, token);
        var authority = ISlotEpochAuthority.Mock(MockBehavior.Strict);
        _ = authority.IsPublishedSource(Target, 3, "cache", Key).Returns(false);
        _ = authority.CanApplyActivation(intent, 12, "cache", Key).Returns(true);
        var calls = 0;
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token);
        var activation = new ReplicaTargetActivation(harness.Cache, harness.Physical, static _ => FrozenAt.Index, authority.Object)
        {
            PersistSource = async (group, index, stopping) =>
            {
                stopping.ThrowIfCancellationRequested();
                _ = await Assert.That((group, index)).IsEqualTo((Source.ToString("N"), FrozenAt.Index));
                if (++calls == 1)
                {
                    if (!cancel)
                        throw new IOException("Source flush failed.");

                    await attempt.CancelAsync();
                    attempt.Token.ThrowIfCancellationRequested();
                }
            },
        };
        var applier = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, Target.ToString("N"), "n1")
        {
            ReplicaGroup = Target,
            SourceAuthority = new ReplicaSourceAuthority(),
            TargetActivation = activation,
        };
        var pending = applier.CatchUpAsync(log, 2, 3, attempt.Token);
        if (cancel)
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(pending, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        else
            _ = await NodeAsyncAssert.ThrowsAsync<IOException>(pending, TimeSpan.FromSeconds(2), TimeProvider.System, token);

        _ = await Assert.That((calls, applier.AppliedIndex)).IsEqualTo((1, 2UL));
        await VerifyAsync(harness, origin, "source", token);
        await applier.CatchUpAsync(log, 2, 3, token);
        _ = await Assert.That((calls, applier.AppliedIndex)).IsEqualTo((2, 3UL));
        await VerifyAsync(harness, new ReplicaEntryOrigin(Target, 3), "target", token);
    }

    /// <summary>Late source replay must finish before the target can publish an applied activation.</summary>
    /// <param name="known">Whether the catalog already confirms that the source is local.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task TargetBeforeSourceRegistration(bool known, CancellationToken token)
    {
        using var directory = new TempDirectory("late-source");
        await using var journal = await StallableJournal.CreateAsync(directory, false, token);
        var harness = new FusedWriteHarness(directory, journal);
        var intent = Intent with { Slot = RedisHashSlot.GetSlot(Key) };
        var freeze = new HandoffLogPosition(2, 1);
        await using var log = Open(directory, TimeProvider.System);
        await StageAsync(log, intent, freeze, token);
        var authority = ISlotEpochAuthority.Mock(MockBehavior.Strict);
        _ = authority.IsSourceAssignedLocally(Source, 12).Returns(known ? true : null);
        _ = authority.IsPublishedSource(Target, 3, "cache", Key).Returns(false);
        _ = authority.CanApplyActivation(intent, 12, "cache", Key).Returns(true);
        var source = Source.ToString("N");
        await using var late = new FollowerLog(Path.Join(directory, "source"), source, GroupComposition.Create(source), NullLogger<FollowerLog>.Instance, TimeProvider.System);
        ReplicaGroupApplier? local = null;
        var activation = new ReplicaTargetActivation(harness.Cache, harness.Physical, _ => local?.AppliedIndex, authority.Object)
        {
            PersistSource = async (group, index, stopping) =>
            {
                _ = await Assert.That((group, index)).IsEqualTo((source, freeze.Index));
                await local!.FlushAsync(late, journal.Journal, stopping);
            },
        };
        var target = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, Target.ToString("N"), "n1")
        {
            ReplicaGroup = Target,
            SourceAuthority = new ReplicaSourceAuthority(),
            TargetActivation = activation,
        };
        _ = await NodeAsyncAssert.ThrowsAsync<ReplicaUnseededException>(target.CatchUpAsync(log, 2, 3, token), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(target.AppliedIndex).IsEqualTo(2UL);
        _ = await Assert.That(harness.Physical.GetEntry(new CacheKey("cache", Key), token)).IsNull();

        local = await ReplaySourceAsync(late, harness, intent, freeze, token);
        await VerifyAsync(harness, new ReplicaEntryOrigin(Source, 1), "source", token);
        await target.CatchUpAsync(log, 2, 3, token);
        _ = await Assert.That((await late.GetStatusAsync(token)).LastAppliedIndex).IsEqualTo(freeze.Index);
        _ = await Assert.That(target.AppliedIndex).IsEqualTo(3UL);
        var cleanup = new ReplicaSourceRetirement(harness.Cache, harness.Physical);
        await cleanup.ReclaimAsync(new ReplicaSourceHandoffRecord(1, ReplicaTargetStageTests.Cluster, new(3, 1), ReplicaSourceHandoffAction.Retire, intent, 12, freeze, new(2, 2), new(3, 2)), token);
        await VerifyAsync(harness, new ReplicaEntryOrigin(Target, 3), "target", token);
    }

    private static async Task<ReplicaGroupApplier> ReplaySourceAsync(
        FollowerLog log, FusedWriteHarness harness, HandoffInterval intent, HandoffLogPosition freeze, CancellationToken token)
    {
        await log.OpenSeededAsync(token);
        var factory = new ReplicaMutationFactory(new StubCache(), "n1", 1, TimeProvider.System, NullLogger.Instance);
        var put = factory.PrepareSet(NewOperationId(), "cache", Key, Entry("source"), 1);
        var fence = new ReplicaSourceHandoffRecord(1, ReplicaTargetStageTests.Cluster, freeze, ReplicaSourceHandoffAction.Freeze, intent);
        FollowerLogEntry[] entries = [new(1, 1, put.CanonicalPayload), new(2, 1, ReplicaSourceHandoffCodec.Encode(fence))];
        _ = await Assert.That((await log.AppendAsync(new FollowerLogAppendRequest("n1", 1, 0, 0, 0, entries), token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(2, token)).Success).IsTrue();
        var owners = INodeLocator.Mock(MockBehavior.Strict);
        _ = owners.GetOwner("cache", Key).Returns(log.GroupId);
        var applier = new ReplicaGroupApplier(harness.Cache, NullLogger.Instance, log.GroupId, "n1")
        {
            ReplicaGroup = Source,
            SourceAuthority = new ReplicaSourceAuthority(),
            Owners = owners.Object,
        };
        await applier.CatchUpAsync(log, 0, 2, token);
        return applier;
    }

    private static async Task StageAsync(FollowerLog log, HandoffInterval intent, HandoffLogPosition freeze, CancellationToken token)
    {
        await log.OpenSeededAsync(token);
        var item = new ReplicaHandoffImageItem(new ReplicaStateEntry("cache", Encoding.UTF8.GetBytes(Key), ReplicaCacheApplier.EncodeEntry(Entry("target")), 0));
        var bytes = ReplicaHandoffImageCodec.Encode(in item);
        var hash = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(bytes));
        var seal = new ReplicaTargetStageRecord(1, ReplicaTargetStageTests.Cluster, new(2, 2), ReplicaTargetStageAction.Seal, intent, freeze, 1, Digest: hash);
        var activation = seal with { Position = new(3, 2), Action = ReplicaTargetStageAction.Activate, ActivationDecisionIndex = 12, SealedAt = seal.Position };
        await AppendAsync(log, Chunk(intent, 1, 0, bytes) with { SourceFreeze = freeze }, token);
        await AppendAsync(log, seal, token);
        await ApplyThroughAsync(log, 2, token);
        await AppendAsync(log, activation, token);
        _ = await Assert.That((await log.AdvanceCommitAsync(3, token)).Success).IsTrue();
        _ = await ReplicaOutcomeRecovery.RestoreAsync(log, TimeProvider.System, token, true);
    }

    private static async Task VerifyAsync(FusedWriteHarness harness, ReplicaEntryOrigin origin, string value, CancellationToken token)
    {
        var current = harness.Physical.GetEntry(new CacheKey("cache", Key), token);
        _ = await Assert.That(current?.ReplicaOrigin).IsEqualTo(origin);
        _ = await Assert.That(Encoding.UTF8.GetString(current!.Value.Memory.Span)).IsEqualTo(value);
    }
}
