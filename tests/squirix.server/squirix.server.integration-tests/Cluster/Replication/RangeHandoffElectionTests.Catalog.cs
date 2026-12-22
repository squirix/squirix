using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using Step = Squirix.Server.Node.Services.RangeHandoffProgress.Action;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
    /// <summary>X01. Two competing claims share one append request but have distinct WAL positions.</summary>
    /// <param name="reverse">Which target proposed first.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ElectionReplaysOnlyTheWinningReservation(bool reverse, CancellationToken token)
    {
        using var root = new TempDirectory("catalog-range-overlap");
        await using var catalog = new Group(root, Metadata);
        await catalog.StartAsync(token);
        var projection = new ElectionProjection(Create(), catalog);
        var rival = Move(60, Left, D);
        var (winner, loser) = reverse ? (rival, First) : (First, rival);
        ulong before = catalog.Index;
        await catalog.AppendCompetingAsync(new(RangeCatalogAction.Reserve, before, winner),
            new(RangeCatalogAction.Reserve, before + 1, loser), token);
        await catalog.IsolateAsync(token);
        await catalog.ReplaceAsync(token);
        var state = await catalog.RecoverCatalogAsync(token);
        _ = await Assert.That(state.Ranges!.Metadata.Decisions.Length).IsEqualTo(1);
        _ = await Assert.That(state.Ranges.Metadata.Decisions[0].Change.Attempt).IsEqualTo(winner.Attempt);
        var stale = await catalog.DecideAsync(state, new(RangeCatalogAction.Reserve, before, loser), token);
        _ = await Assert.That(stale.Revision).IsEqualTo(state.Revision);
        var denied = RangeHandoffProof.Identity(Cluster, loser);
        _ = await Assert.That(RangeHandoffProgress.Next(stale, denied, null, null, null)).IsEqualTo(Step.Wait);
        _ = await Assert.That(RangeHandoffProof.Find(stale, denied)).IsNull();
        await projection.VerifyAsync(7, false);
    }

    /// <summary>X06/X07. Commit and abort race across a catalog election. The seal is recovered from another voter.</summary>
    /// <param name="abort">Whether the abort wins.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DecisionRemainsExclusiveAcrossElections(bool abort, CancellationToken token)
    {
        using var root = new TempDirectory("catalog-range-decision");
        await using var catalog = new Group(root, Metadata);
        await using var source = new Group(root, A);
        await using var target = new Group(root, B);
        await catalog.StartAsync(token);
        await source.StartAsync(token);
        await target.StartAsync(token);
        var state = Create();
        var projection = new ElectionProjection(state, catalog, source, target);
        state = await catalog.DecideAsync(state, new(RangeCatalogAction.Reserve, catalog.Index, First), token);
        var id = RangeHandoffProof.Identity(Cluster, First);
        var freeze = await AppendAsync(source, RangeHandoffProgress.ParticipantStep(state, id, null, null));
        var (seal, manifest) = await SealAsync(freeze);
        var commit = RangeHandoffProgress.CatalogStep(state, id, freeze, seal, manifest);
        var cancel = new RangeCatalogCommand(RangeCatalogAction.Abort, state.Revision, First);
        if (!abort)
            state = await catalog.DecideAsync(state, commit, token);

        await target.IsolateAsync(token);
        await target.ReplaceAsync(token);
        await catalog.IsolateAsync(token);
        await catalog.ReplaceAsync(token);
        state = await catalog.RecoverCatalogAsync(token);
        seal = target.Read(id)!;
        _ = await Assert.That(seal.Position.Term).IsLessThan(target.Term);
        _ = await Assert.That(seal.Digest).IsEqualTo(manifest.Digest);
        if (abort)
            state = await catalog.DecideAsync(state, cancel, token);

        var loser = abort ? commit : cancel;
        var refused = await catalog.DecideAsync(state, loser with { ExpectedRevision = state.Revision }, token);
        _ = await Assert.That(refused.Revision).IsEqualTo(state.Revision);
        var decision = RangeHandoffProof.Find(await catalog.RecoverCatalogAsync(token), id)!;
        _ = await Assert.That(decision.Aborted).IsEqualTo(abort);
        _ = await Assert.That(decision.Decision).IsEqualTo(state.Revision);
        _ = await Assert.That(RangeHandoffProof.Matches(decision, freeze, true)).IsFalse();
        if (!abort)
        {
            _ = await Assert.That(RangeHandoffProgress.Next(state, id, freeze, seal, null)).IsEqualTo(Step.Activate);
            _ = await Assert.That(RangeHandoffProgress.Next(state, id, freeze, seal with { Digest = new string('a', 64) }, null)).IsEqualTo(Step.Wait);
            _ = await Assert.That(RangeHandoffProgress.Next(state, id, null, seal, null)).IsEqualTo(Step.Activate);
            _ = await Assert.That(RangeHandoffProgress.Next(state, id, null, seal with { Digest = new string('a', 64) }, null)).IsEqualTo(Step.Wait);
            var activation = RangeHandoffProgress.ParticipantStep(state, id, null, seal) with { Position = new(seal.Position.Index + 1, seal.Position.Term) };
            _ = await Assert.That(RangeHandoffProgress.Next(state, id, null, activation, null)).IsEqualTo(Step.Publish);
            _ = await Assert.That(RangeHandoffProgress.CatalogStep(state, id, null, activation, null).Applied).IsEqualTo(activation.Position);
            await projection.VerifyAsync(12, false);
            return;
        }

        _ = await Assert.That(RangeHandoffProgress.Next(state, id, freeze, seal, null)).IsEqualTo(Step.AbortTarget);
        var invalidation = RangeHandoffProgress.ParticipantStep(state, id, freeze, seal);
        _ = await Assert.That(invalidation.Step).IsEqualTo(RangeTransferStep.Abort);
        _ = await Assert.That(source.Read(id)!.Step).IsEqualTo(RangeTransferStep.Freeze);
        var invalidated = await AppendAsync(target, invalidation);
        var release = await AppendAsync(source, RangeHandoffProgress.ParticipantStep(state, id, freeze, invalidated));
        _ = await Assert.That(release.Step).IsEqualTo(RangeTransferStep.ReleaseFence);
        state = await catalog.DecideAsync(state, RangeHandoffProgress.CatalogStep(state, id, release, invalidated, null), token);
        _ = await Assert.That(RangeHandoffProof.Matches(RangeHandoffProof.Find(state, id)!, freeze, true)).IsFalse();

        var resized = Move(70, Left, B) with { Through = FirstBoundary() };
        state = await catalog.DecideAsync(state, new(RangeCatalogAction.Reserve, state.Revision, resized), token);
        var fresh = RangeHandoffProof.Identity(Cluster, resized);
        var fence = await AppendAsync(source, RangeHandoffProgress.ParticipantStep(state, fresh, null, null));
        var (ready, export) = await SealAsync(fence);
        _ = await Assert.That(RangeHandoffProgress.Next(state, fresh, fence, seal, export)).IsEqualTo(Step.Wait);
        _ = await Assert.That(RangeHandoffProgress.Next(state, fresh, freeze, ready, export)).IsEqualTo(Step.Wait);
        _ = await Assert.That(RangeHandoffProgress.Next(state, fresh, fence, ready, manifest)).IsEqualTo(Step.Wait);
        _ = await Assert.That(RangeHandoffProgress.Next(state, fresh, fence, ready, export with { Digest = new string('b', 64) })).IsEqualTo(Step.Wait);
        var wrong = ready with { Identity = fresh with { TargetConfiguration = 2 } };
        _ = await Assert.That(RangeHandoffProgress.Next(state, fresh, fence, wrong, export)).IsEqualTo(Step.Wait);
        _ = await Assert.That(RangeHandoffProgress.Next(state, fresh, fence, ready, export)).IsEqualTo(Step.Commit);
        await projection.VerifyAsync(17, false);

        async Task<RangeTransferRecord> AppendAsync(Group group, RangeTransferRecord proposal)
        {
            var stamp = new HandoffLogPosition(group.Index + 1, group.Term);
            var record = proposal with
            {
                Position = stamp,
                Freeze = proposal.Step == RangeTransferStep.Freeze ? stamp : proposal.Freeze,
                Seal = proposal.Step == RangeTransferStep.Seal ? stamp : proposal.Seal,
            };
            if (!RangeHandoffProof.Matches(RangeHandoffProof.Find(state, record.Identity)!, record, true))
                throw new InvalidDataException("Stale attempt.");
            await group.AppendAsync(record, token);
            return record;
        }

        async Task<(RangeTransferRecord Seal, RangeTransferManifest Export)> SealAsync(RangeTransferRecord bound)
        {
            using var image = new MemoryStream(bound.Encode(), writable: false);
            var proof = await RangeTransferChunks.SendAsync(bound, image, image.Length, async (sequence, data, digest, _) =>
            {
                await AppendAsync(target, new(bound.Identity, default, RangeTransferStep.Chunk, bound.Position, sequence, digest, data));
            }, token);
            var sealedRecord = await AppendAsync(target, new(bound.Identity, default, RangeTransferStep.Seal, bound.Position, proof.Count, proof.Digest));
            return (sealedRecord, proof);
        }
    }

    private static HandoffBoundary FirstBoundary()
    {
        for (byte i = 65; i < 91; i++)
        {
            byte[] key = [i];
            if (RangePartitioner.HashUtf8(key) < Left.End)
                return HandoffBoundary.FromKey("cache", key);
        }

        throw new InvalidOperationException("No key in the left half.");
    }
}
