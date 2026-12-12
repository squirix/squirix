using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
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
        await harness.Cache.SetEntryAsync(NewOperationId(), "cache", Key, Entry("source").WithReplicaOrigin(in origin), null, (true, null), token);
        await using var log = Open(directory, TimeProvider.System);
        var intent = Intent with { Slot = RedisHashSlot.GetSlot(Key) };
        await StageAsync(log, intent, token);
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

    private static async Task StageAsync(FollowerLog log, HandoffInterval intent, CancellationToken token)
    {
        await log.OpenSeededAsync(token);
        var item = new ReplicaHandoffImageItem(new ReplicaStateEntry("cache", Encoding.UTF8.GetBytes(Key), ReplicaCacheApplier.EncodeEntry(Entry("target")), 0));
        var bytes = ReplicaHandoffImageCodec.Encode(in item);
        var hash = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(bytes));
        var seal = new ReplicaTargetStageRecord(1, ReplicaTargetStageTests.Cluster, new(2, 2), ReplicaTargetStageAction.Seal, intent, FrozenAt, 1, Digest: hash);
        var activation = seal with { Position = new(3, 2), Action = ReplicaTargetStageAction.Activate, ActivationDecisionIndex = 12, SealedAt = seal.Position };
        await AppendAsync(log, Chunk(intent, 1, 0, bytes), token);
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
