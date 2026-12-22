using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Only the first overlapping proposal may drive the data groups after a metadata election.</summary>
    /// <param name="replicas">Data voters per group.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(40_000)]
    public Task OverlapSurvivesCatalogElection(int replicas, CancellationToken token) =>
        ParallelSlots.VerifyAsync(replicas, false, true, ParallelSchedule.Overlap, token);

    private sealed partial class ParallelSlots
    {
        private static class Overlap
        {
            internal static async Task RunAsync(ParallelSlots scenario, (ServerApplication App, Uri Address)[] hosts, CursorHosts control, CancellationToken token)
            {
                var initial = await PrepareAsync(hosts, token);
                var keys = Select(initial);
                var owner = keys[1].Route;
                var target = initial.Ranges!.Routes[3].Owner;
                var groups = (Source: owner.Owner.ToString("N"), Target: target.ToString("N"));
                var pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.WaitForViewsAsync(pair, initial.Revision, token);
                var model = Keys.Bind(scenario, initial, keys);
                foreach (var key in keys)
                    await CursorWire.WriteAsync(pair.Source, key.Route.Epoch, Values(key, "before"), key.History, token);

                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                var first = Proposal(initial, keys[1].Route, target);
                var rival = Proposal(initial, keys[1].Route, target);
                var pending = await ReserveOverlapAsync(metadata, first, rival, keys[1], token);
                await BindBatchAsync(pending, model, keys);
                await scenario.EvidenceAsync(metadata, "reserved", keys, model, token);
                metadata = await scenario.ReplaceAsync(hosts, control, metadata, token);
                await scenario.EvidenceAsync(metadata, "recovered", keys, model, token);
                var view = metadata.App.Services.Require<CatalogHostState>().Current!;
                var stale = RangeHandoffProof.Identity(view.ClusterId, rival);
                var refused = await metadata.Committer.CommitCatalogAsync(Reserve(view, rival), token);
                _ = await Assert.That(RangeHandoffProof.Find(refused, stale)).IsNull();
                _ = await Assert.That(model.ReserveRange(pending.Slot, pending.Slot + 1, owner.Owner, target, owner.Epoch, refused.Revision + 1)).IsFalse();
                var invalid = new CatalogLogCommand(CatalogLogCommand.RangeVersion, view.ClusterId, 0, 0, CatalogOperation.Range, null, null, null,
                    Range: new RangeCatalogCommand(RangeCatalogAction.Abort, refused.Revision, rival));
                refused = await metadata.Committer.CommitCatalogAsync(invalid, token);
                _ = await Assert.That(RangeHandoffProof.Find(refused, pending.Intent)!.Reservation).IsEqualTo(pending.ClaimIndex);
                await scenario.EvidenceAsync(metadata, "refused", keys, model, token);

                pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.WaitForViewsAsync(pair, refused.Revision, token);
                await RejectAsync(pair.Source, metadata, new(stale, default, RangeTransferStep.Freeze, default, 0, ReplicaTargetStageDigest.Empty), token);
                var receipt = await FreezeAsync(metadata, pending, token);
                _ = await Assert.That(model.Freeze(pending.Slot, pending.AttemptIndex)).IsTrue();
                byte[] bytes = [1];
                await RejectAsync(pair.Target, metadata, new(stale, default, RangeTransferStep.Chunk, receipt.Position, 0, ReplicaTargetStageDigest.Hash(bytes), bytes), token);
                await scenario.DecideAsync(metadata, pending, model, keys, token);
                view = metadata.App.Services.Require<CatalogHostState>().Current!;
                await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
                var proof = RangeHandoffProof.Find(view, pending.Intent)!;
                var stage = await RangeHandoffDriver.ReadLocalAsync(pair.Target.Committer, target, pending.Intent, token);
                _ = await Assert.That(stage!.Identity).IsEqualTo(pending.Intent);
                _ = await Assert.That(stage.Position).IsEqualTo(proof.Ready!.Value);
                await RejectAsync(pair.Target, metadata, new(stale, default, RangeTransferStep.Activate, proof.Barrier!.Value, stage.Sequence,
                    proof.Digest!, Seal: stage.Position, Decision: new(proof.Decision, proof.DecisionTerm)), token);
                await scenario.PublishAsync(metadata, pending, model, keys, token);
                await VerifyActiveAsync(pair, keys[1], owner.Epoch, "before", token);
                var remaining = await BeginAsync(metadata, keys[0], target, model, keys, token);
                await scenario.FinishAsync(metadata, remaining, model, keys, token);
                await VerifyActiveAsync(pair, keys[0], owner.Epoch, "before", token);
                await CursorWire.ReadAsync(pair.Source, keys[2].Route.Epoch, Values(keys[2], "before"), keys[2].History, token);
                await scenario.EvidenceAsync(metadata, "verified", keys, model, token);
            }

            private static async Task<ParallelBatch> ReserveOverlapAsync(
                Authority metadata, RangeChange first, RangeChange rival, Keys key, CancellationToken token)
            {
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                var before = catalog.Current!;
                var alternative = Reserve(before, rival);
                var alone = RangeDecisionLedger.Apply(before, alternative.Range!, before.Revision + 1, metadata.Term);
                var stale = RangeHandoffProof.Identity(before.ClusterId, rival);
                _ = await Assert.That(RangeHandoffProof.Find(alone, stale)).IsNotNull();
                Task<CatalogCheckpoint> winner;
                Task<CatalogCheckpoint> loser;
                using (await metadata.Committer.Gate.LockAsync(token))
                {
                    winner = metadata.Committer.CommitCatalogAsync(Reserve(before, first), token);
                    loser = metadata.Committer.CommitCatalogAsync(alternative, token);
                    _ = await Assert.That(winner.IsCompleted || loser.IsCompleted).IsFalse();
                }

                var results = await Task.WhenAll(winner, loser);
                var id = RangeHandoffProof.Identity(before.ClusterId, first);
                _ = await Assert.That(RangeHandoffProof.Find(results[0], id)).IsNotNull();
                _ = await Assert.That(RangeHandoffProof.Find(results[1], stale)).IsNull();
                // Repeat with a fresh CAS so a stale revision cannot mask a missing overlap check.
                var rejected = await metadata.Committer.CommitCatalogAsync(Reserve(catalog.Current!, rival), token);
                _ = await Assert.That(RangeHandoffProof.Find(rejected, stale)).IsNull();
                return new ParallelBatch(rejected, id, key);
            }

            private static async Task RejectAsync(Authority endpoint, Authority metadata, RangeTransferRecord record, CancellationToken token)
            {
                var request = new RangePeerFrame
                {
                    Action = RangePeerAction.Append, Group = record.Group, Identity = record.Identity, Term = endpoint.Term, Record = record,
                };
                _ = await Assert.That(request.IsRequest()).IsTrue();
                var handler = (IRangeHandoffHandler)endpoint.App.Services.Require<IHandoffPeerHandler>();
                var sender = metadata.App.Services.Require<CatalogHostState>().LocalNodeId;
                _ = await Assert.That(await handler.ExecuteRangeAsync(sender, request, token)).IsNull();
            }
        }
    }
}
