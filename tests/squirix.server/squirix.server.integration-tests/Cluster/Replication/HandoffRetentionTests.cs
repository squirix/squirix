using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.HandoffPrecopyTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Verifies durable handoff boundaries across changes in authority.</summary>
public sealed class HandoffRetentionTests
{
    /// <summary>A later export can finish without releasing an older attempt's suffix on the same source.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task EarlierPinOutlivesIndependentRelease(CancellationToken token)
    {
        using var directory = new TempDirectory("retained-exports");
        var other = Intent with { Slot = Slot + 1, ClaimIndex = 11, AttemptIndex = 12 };
        var begin = new ReplicaTargetStageRecord(1, HandoffPrecopyTests.Cluster, new(5, 1), ReplicaTargetStageAction.BeginPrecopy, other, new(4, 1), SourceImage: true);
        var provisional = begin with { Position = new(6, 1), Action = ReplicaTargetStageAction.PrecopySeal, Digest = ReplicaTargetStageDigest.Empty };
        var freeze = new ReplicaSourceHandoffRecord(1, HandoffPrecopyTests.Cluster, new(7, 1), ReplicaSourceHandoffAction.Freeze, other);
        var seal = provisional with { Position = new(8, 1), Action = ReplicaTargetStageAction.Seal, SourceFreeze = freeze.Position };
        var release = seal with { Position = new(9, 1), Action = ReplicaTargetStageAction.ReleaseSource, ActivationDecisionIndex = 14, SealedAt = seal.Position };
        await using (var original = Open(directory, Source))
        {
            await original.OpenSeededAsync(token);
            await AppendAsync(original, [Mutation(1, 1, 10), .. Precopy(new(1, 1), 2, ImageBytes(10, 1), true), Entry(begin), Entry(provisional)], token);
            IFollowerLog shared = original;
            _ = await Assert.That((await shared.ReadPrecopyStageAsync(Slot, 6, token))!.FirstIndex).IsEqualTo(2UL);
            _ = await Assert.That((await shared.ReadPrecopyStageAsync(other.Slot, 6, token))!.FirstIndex).IsEqualTo(5UL);
            await AppendAsync(original, [new(7, 1, ReplicaSourceHandoffCodec.Encode(freeze)), Entry(seal), Entry(release)], token);
            _ = await Assert.That((await original.AdvanceAppliedAsync(9, token)).Success).IsTrue();
            _ = await Assert.That(await shared.ReadPrecopyStageAsync(other.Slot, 9, token)).IsNull();
            _ = await Assert.That((await shared.ReadTargetStageAsync(other.Slot, 9, token))!.ActivationDecisionIndex).IsEqualTo(14UL);
        }

        await using var reopened = Open(directory, Source);
        await reopened.OpenAsync(token);
        IFollowerLog log = reopened;
        await AppendAsync(reopened, [Mutation(10, 2, 19)], token);
        _ = await Assert.That((await reopened.AdvanceAppliedAsync(10, token)).Success).IsTrue();
        _ = await Assert.That(await reopened.CompactThroughAsync(10, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
        var retained = (await log.ReadPrecopyStageAsync(Slot, 10, token))!;
        var barrier = new ReplicaSourceHandoffRecord(1, HandoffPrecopyTests.Cluster, new(11, 2), ReplicaSourceHandoffAction.Freeze, Intent);
        _ = await Assert.That(await ReplicaPrecopyReplay.RecoverAsync(log, retained, barrier, 11, token)).IsNull();
        await AppendAsync(reopened, [new(11, 2, ReplicaSourceHandoffCodec.Encode(barrier))], token);
        _ = await Assert.That((await reopened.AdvanceAppliedAsync(11, token)).Success).IsTrue();
        _ = await Assert.That(await ReplicaPrecopyReplay.RecoverAsync(log, retained, barrier, 11, token)).IsNotNull();
        var abort = Stage(new(12, 2), ReplicaTargetStageAction.Abort, null) with { AbortIndex = 15, SourceImage = true };
        await AppendAsync(reopened, [Entry(abort)], token);
        _ = await Assert.That((await reopened.AdvanceAppliedAsync(12, token)).Success).IsTrue();
        _ = await Assert.That(await log.ReadPrecopyStageAsync(Slot, 12, token)).IsNull();
        _ = await Assert.That(await reopened.CompactThroughAsync(12, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
    }
}
