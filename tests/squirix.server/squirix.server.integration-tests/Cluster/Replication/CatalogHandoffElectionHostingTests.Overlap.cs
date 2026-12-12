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
                var state = hosts[0].App.Services.Require<CatalogHostState>();
                await state.WaitUntilAsync(static value => value.Current?.Slots != null, TimeSpan.FromSeconds(20), TimeProvider.System, token);
                var initial = state.Current!;
                var keys = Select(initial);
                var owner = initial.Slots!.Find(keys[0].Slot);
                var target = Other(initial.Groups!, owner.GroupId);
                var groups = (Source: owner.GroupId.ToString("N"), Target: target.ToString("N"));
                var pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.WaitForViewsAsync(pair, initial.Revision, token);
                var model = Keys.Bind(scenario, initial, keys);
                foreach (var key in keys)
                    await CursorWire.WriteAsync(pair.Source, owner.Epoch, Values(key, "before"), key.History, token);

                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                var range = new CatalogTransferRange(keys[0].Slot, keys[1].Slot + 1);
                var other = new CatalogTransferRange(keys[1].Slot, keys[2].Slot + 1);
                var first = new CatalogTransferCommand(CatalogTransferAction.Claim, range.Start, 0, 0, owner.GroupId, target, owner.Epoch, Range: range);
                var rival = first with { Slot = other.Start, Range = other };
                var index = await ReserveOverlapAsync(metadata, first, rival, model, token);
                await scenario.EvidenceAsync(metadata, "reserved", keys, model, token);
                metadata = await scenario.ReplaceAsync(hosts, control, metadata, token);
                await scenario.EvidenceAsync(metadata, "recovered", keys, model, token);
                _ = await Assert.That(await metadata.Committer.CommitTransferAsync(initial.ClusterId, rival, token)).IsFalse();
                var invalid = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, other.Start, index + 1, 0);
                _ = await Assert.That(await metadata.Committer.CommitTransferAsync(initial.ClusterId, invalid, token)).IsFalse();
                await scenario.EvidenceAsync(metadata, "refused", keys, model, token);

                var pending = await BeginAsync(metadata, (other.Start, range), owner, target, model, keys, token);
                pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await RejectBeforeStagingAsync(pair, metadata, pending, model, token);
                await scenario.DecideAsync(metadata, pending, model, keys, token);
                await RejectLosingAttemptAsync(pair, metadata, pending.Intent, token);
                await scenario.PublishAsync(metadata, pending, model, keys, token);
                await VerifyActiveAsync(pair, keys[1], owner.Epoch, "before", token);
                var remaining = await BeginAsync(metadata, (range.Start, range), owner, target, model, keys, token);
                await scenario.FinishAsync(metadata, remaining, model, keys, token);
                await VerifyActiveAsync(pair, keys[0], owner.Epoch, "before", token);
                await CursorWire.ReadAsync(pair.Source, owner.Epoch, Values(keys[2], "before"), keys[2].History, token);
                await scenario.EvidenceAsync(metadata, "verified", keys, model, token);
            }

            private static async Task<ulong> ReserveOverlapAsync(
                Authority metadata, CatalogTransferCommand first, CatalogTransferCommand rival, SlotRangeTrace model, CancellationToken token)
            {
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                var cluster = catalog.Current!.ClusterId;
                var alone = CatalogTransferLedger.Apply(catalog.Current, rival, catalog.Current.Revision + 1);
                _ = await Assert.That(CatalogTransferLedger.Find(alone.Transfers, rival.Slot)?.Range).IsEqualTo(rival.Range);
                Task<bool> winner;
                Task<bool> loser;

                // The first submit cannot detach the cohort until the second has joined it.
                using (await metadata.Committer.Gate.LockAsync(token))
                {
                    winner = metadata.Committer.CommitTransferAsync(cluster, first, token);
                    loser = metadata.Committer.CommitTransferAsync(cluster, rival, token);
                    _ = await Assert.That(winner.IsCompleted || loser.IsCompleted).IsFalse();
                }

                var accepted = await Task.WhenAll(winner, loser);
                _ = await Assert.That((accepted[0], accepted[1])).IsEqualTo((true, false));
                var index = CatalogTransferLedger.Find(catalog.Current.Transfers, first.Slot)!.ClaimIndex;
                _ = await Assert.That(model.Reserve(first.Slot, first.Range!.End, first.Source, first.Target, first.Epoch, index)).IsTrue();
                _ = await Assert.That(model.Reserve(rival.Slot, rival.Range!.End, rival.Source, rival.Target, rival.Epoch, index + 1)).IsFalse();
                return index;
            }

            private static async Task RejectBeforeStagingAsync(
                (Authority Source, Authority Target) pair, Authority metadata, CursorHandoff.PendingBatch pending, SlotRangeTrace model, CancellationToken token)
            {
                var winner = pending.Intent;
                var stale = winner with { ClaimIndex = winner.ClaimIndex + 1 };
                _ = await Assert.That(stale.IsValid()).IsTrue();
                await CreateRace.WaitForViewsAsync(pair, pending.View.Revision, token);
                var freeze = new ReplicaSourceHandoffRecord(1, pending.View.ClusterId, default, ReplicaSourceHandoffAction.Freeze, stale);
                _ = await Assert.That(await pair.Source.Committer.CommitSourceHandoffAsync(freeze, token)).IsNull();
                var receipt = await CursorWire.SendPeerAsync(metadata, pending, HandoffPeerStep.Freeze, token);
                _ = await Assert.That(receipt.Position).IsNotNull();
                _ = await Assert.That(model.Freeze(winner.Slot, winner.AttemptIndex)).IsTrue();
                var chunk = new ReplicaTargetStageRecord(1, pending.View.ClusterId, default, ReplicaTargetStageAction.Chunk, stale, receipt.Position, Payload: new byte[] { 1 });
                _ = await Assert.That(await pair.Target.Committer.CommitTargetStageAsync(chunk, token)).IsNull();
            }

            private static async Task RejectLosingAttemptAsync(
                (Authority Source, Authority Target) pair, Authority metadata, HandoffInterval winner, CancellationToken token)
            {
                var view = metadata.App.Services.Require<CatalogHostState>().Current!;
                var batch = CatalogTransferLedger.Find(view.Transfers, winner.Slot)!.Batch!;
                var proof = batch.Decision!;
                var stale = winner with { ClaimIndex = winner.ClaimIndex + 1 };
                _ = await Assert.That(stale.IsValid()).IsTrue();
                await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
                _ = await Assert.That(pair.Target.Committer.Registry.TryGetLog(pair.Target.Committer.GroupId, out var log)).IsTrue();
                var stage = await log!.ReadTargetStageAsync(winner.Slot, proof.Ready.Index, token);
                _ = await Assert.That(stage!.Intent).IsEqualTo(winner);
                var activation = new ReplicaTargetStageRecord(
                    1,
                    view.ClusterId,
                    default,
                    ReplicaTargetStageAction.Activate,
                    stale,
                    proof.Freeze,
                    stage.ChunkCount,
                    Digest: proof.ManifestDigest,
                    ActivationDecisionIndex: batch.DecisionIndex,
                    SealedAt: proof.Ready);
                _ = await Assert.That(await pair.Target.Committer.CommitTargetStageAsync(activation, token)).IsNull();
            }
        }
    }
}
