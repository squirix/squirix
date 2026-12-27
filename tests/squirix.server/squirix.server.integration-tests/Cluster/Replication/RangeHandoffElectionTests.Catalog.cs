using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using Step = Squirix.Server.Node.Services.RangeHandoffProgress.Action;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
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
        await new CatalogElection(catalog, source, target, token).RunAsync(abort);
    }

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
        var projection = new ElectionProjection(Fixture.Create(), catalog);
        var rival = Fixture.Move(60, Left, D);
        var (winner, loser) = reverse ? (rival, First) : (First, rival);
        var before = catalog.Index;
        await catalog.AppendCompetingAsync(
            new RangeCatalogCommand(RangeCatalogAction.Reserve, before, winner),
            new RangeCatalogCommand(RangeCatalogAction.Reserve, before + 1, loser),
            token);
        await catalog.IsolateAsync(token);
        await catalog.ReplaceAsync(token);
        var state = await catalog.RecoverCatalogAsync(token);
        _ = await Assert.That(state.Ranges!.Metadata.Decisions.Length).IsEqualTo(1);
        _ = await Assert.That(state.Ranges.Metadata.Decisions[0].Change.Attempt).IsEqualTo(winner.Attempt);
        var stale = await catalog.DecideAsync(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, before, loser), token);
        _ = await Assert.That(stale.Revision).IsEqualTo(state.Revision);
        var denied = RangeHandoffProof.Identity(Cluster, loser);
        _ = await Assert.That(RangeHandoffProgress.Next(stale, denied, null, null, null)).IsEqualTo(Step.Wait);
        _ = await Assert.That(RangeHandoffProof.Find(stale, denied)).IsNull();
        await projection.VerifyAsync(7, false);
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

    private sealed class CatalogElection
    {
        private readonly Group _catalog;
        private readonly RangeTransferIdentity _id;
        private readonly ElectionProjection _projection;
        private readonly Group _source;
        private readonly Group _target;
        private readonly CancellationToken _token;
        private CatalogCheckpoint _state;

        internal CatalogElection(Group catalog, Group source, Group target, CancellationToken token)
        {
            _catalog = catalog;
            _source = source;
            _target = target;
            _token = token;
            _state = Fixture.Create();
            _projection = new ElectionProjection(_state, _catalog, _source, _target);
            _id = RangeHandoffProof.Identity(Cluster, First);
        }

        internal async Task RunAsync(bool abort)
        {
            _state = await _catalog.DecideAsync(_state, new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Index, First), _token);
            var freeze = await AppendAsync(_source, RangeHandoffProgress.ParticipantStep(_state, _id, null, null));
            var (seal, manifest) = await SealAsync(freeze);
            var commit = RangeHandoffProgress.CatalogStep(_state, _id, freeze, seal, manifest);
            var cancel = new RangeCatalogCommand(RangeCatalogAction.Abort, _state.Revision, First);
            if (!abort)
                _state = await _catalog.DecideAsync(_state, commit, _token);

            await _target.IsolateAsync(_token);
            await _target.ReplaceAsync(_token);
            await _catalog.IsolateAsync(_token);
            await _catalog.ReplaceAsync(_token);
            _state = await _catalog.RecoverCatalogAsync(_token);
            seal = _target.Read(_id)!;
            _ = await Assert.That(seal.Position.Term).IsLessThan(_target.Term);
            _ = await Assert.That(seal.Digest).IsEqualTo(manifest.Digest);
            if (abort)
                _state = await _catalog.DecideAsync(_state, cancel, _token);

            var loser = abort ? commit : cancel;
            var refused = await _catalog.DecideAsync(_state, loser with { ExpectedRevision = _state.Revision }, _token);
            _ = await Assert.That(refused.Revision).IsEqualTo(_state.Revision);
            var decision = RangeHandoffProof.Find(await _catalog.RecoverCatalogAsync(_token), _id)!;
            _ = await Assert.That(decision.Aborted).IsEqualTo(abort);
            _ = await Assert.That(decision.Decision).IsEqualTo(_state.Revision);
            _ = await Assert.That(RangeHandoffProof.Matches(decision, freeze, true)).IsFalse();
            if (!abort)
            {
                _ = await Assert.That(RangeHandoffProgress.Next(_state, _id, freeze, seal, null)).IsEqualTo(Step.Activate);
                _ = await Assert.That(RangeHandoffProgress.Next(_state, _id, freeze, seal with { Digest = new string('a', 64) }, null)).IsEqualTo(Step.Wait);
                _ = await Assert.That(RangeHandoffProgress.Next(_state, _id, null, seal, null)).IsEqualTo(Step.Activate);
                _ = await Assert.That(RangeHandoffProgress.Next(_state, _id, null, seal with { Digest = new string('a', 64) }, null)).IsEqualTo(Step.Wait);
                var activation = RangeHandoffProgress.ParticipantStep(_state, _id, null, seal) with
                {
                    Position = new HandoffLogPosition(seal.Position.Index + 1, seal.Position.Term),
                };
                _ = await Assert.That(RangeHandoffProgress.Next(_state, _id, null, activation, null)).IsEqualTo(Step.Publish);
                _ = await Assert.That(RangeHandoffProgress.CatalogStep(_state, _id, null, activation, null).Applied).IsEqualTo(activation.Position);
                await _projection.VerifyAsync(12, false);
                return;
            }

            await CheckAbortAsync(freeze, seal, manifest);
        }

        private async Task<RangeTransferRecord> AppendAsync(Group group, RangeTransferRecord proposal)
        {
            var stamp = new HandoffLogPosition(group.Index + 1, group.Term);
            var record = proposal with
            {
                Position = stamp,
                Freeze = proposal.Step == RangeTransferStep.Freeze ? stamp : proposal.Freeze,
                Seal = proposal.Step == RangeTransferStep.Seal ? stamp : proposal.Seal,
            };
            if (!RangeHandoffProof.Matches(RangeHandoffProof.Find(_state, record.Identity)!, record, true))
                throw new InvalidDataException("Stale attempt.");
            await group.AppendAsync(record, _token);
            return record;
        }

        private async Task CheckAbortAsync(RangeTransferRecord freeze, RangeTransferRecord seal, RangeTransferManifest manifest)
        {
            _ = await Assert.That(RangeHandoffProgress.Next(_state, _id, freeze, seal, null)).IsEqualTo(Step.AbortTarget);
            var invalidation = RangeHandoffProgress.ParticipantStep(_state, _id, freeze, seal);
            _ = await Assert.That(invalidation.Step).IsEqualTo(RangeTransferStep.Abort);
            _ = await Assert.That(_source.Read(_id)!.Step).IsEqualTo(RangeTransferStep.Freeze);
            var invalidated = await AppendAsync(_target, invalidation);
            var release = await AppendAsync(_source, RangeHandoffProgress.ParticipantStep(_state, _id, freeze, invalidated));
            _ = await Assert.That(release.Step).IsEqualTo(RangeTransferStep.ReleaseFence);
            _state = await _catalog.DecideAsync(_state, RangeHandoffProgress.CatalogStep(_state, _id, release, invalidated, null), _token);
            _ = await Assert.That(RangeHandoffProof.Matches(RangeHandoffProof.Find(_state, _id)!, freeze, true)).IsFalse();

            var resized = Fixture.Move(70, Left, B) with { Through = FirstBoundary() };
            _state = await _catalog.DecideAsync(_state, new RangeCatalogCommand(RangeCatalogAction.Reserve, _state.Revision, resized), _token);
            var fresh = RangeHandoffProof.Identity(Cluster, resized);
            var fence = await AppendAsync(_source, RangeHandoffProgress.ParticipantStep(_state, fresh, null, null));
            var (ready, export) = await SealAsync(fence);
            _ = await Assert.That(RangeHandoffProgress.Next(_state, fresh, fence, seal, export)).IsEqualTo(Step.Wait);
            _ = await Assert.That(RangeHandoffProgress.Next(_state, fresh, freeze, ready, export)).IsEqualTo(Step.Wait);
            _ = await Assert.That(RangeHandoffProgress.Next(_state, fresh, fence, ready, manifest)).IsEqualTo(Step.Wait);
            _ = await Assert.That(RangeHandoffProgress.Next(_state, fresh, fence, ready, export with { Digest = new string('b', 64) })).IsEqualTo(Step.Wait);
            var wrong = ready with { Identity = fresh with { TargetConfiguration = 2 } };
            _ = await Assert.That(RangeHandoffProgress.Next(_state, fresh, fence, wrong, export)).IsEqualTo(Step.Wait);
            _ = await Assert.That(RangeHandoffProgress.Next(_state, fresh, fence, ready, export)).IsEqualTo(Step.Commit);
            await _projection.VerifyAsync(17, false);
        }

        private async Task<(RangeTransferRecord Seal, RangeTransferManifest Export)> SealAsync(RangeTransferRecord bound)
        {
            await using var image = new MemoryStream(bound.Encode(), false);
            var proof = await RangeTransferChunks.SendAsync(
                bound,
                image,
                image.Length,
                async (sequence, data, digest, ct) =>
                {
                    _ = ct;
                    _ = await AppendAsync(_target, new RangeTransferRecord(bound.Identity, default, RangeTransferStep.Chunk, bound.Position, sequence, digest, data));
                },
                _token);
            var sealedRecord = await AppendAsync(_target, new RangeTransferRecord(bound.Identity, default, RangeTransferStep.Seal, bound.Position, proof.Count, proof.Digest));
            return (sealedRecord, proof);
        }
    }
}
