using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Retries an opposing claim across elections while an independent transfer remains frozen on RF5.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(300_000)]
    public Task ParallelGroupsSurviveLeaderChanges(int replicas, CancellationToken token) =>
        ParallelSlots.VerifyAsync(replicas, false, false, ParallelSchedule.Groups, token);

    private sealed partial class ParallelSlots
    {
        private sealed class GroupMoves
        {
            private readonly ParallelSlots _scenario;

            internal GroupMoves(ParallelSlots scenario)
            {
                _scenario = scenario;
            }

            internal async Task RunAsync((ServerApplication App, Uri Address)[] hosts, CursorHosts control, CancellationToken token)
            {
                var state = hosts[0].App.Services.Require<CatalogHostState>();
                await state.WaitUntilAsync(static value => value.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(40), TimeProvider.System, token);
                var initial = state.Current!;
                var moves = SelectMoves(initial, hosts.Length == 5);
                var keys = new Keys[moves.Length];
                for (var i = 0; i < moves.Length; i++)
                    keys[i] = moves[i].Key;
                var model = Keys.Bind(_scenario, initial, keys);
                for (var i = 0; i < moves.Length; i++)
                {
                    var move = moves[i];
                    var pair = await CreateRace.FindAsync(hosts, move.Groups, null, token);
                    await CreateRace.WaitForViewsAsync(pair, initial.Revision, token);
                    await CursorWire.WriteAsync(pair.Source, move.Owner.Epoch, Values(move.Key, "before"), move.Key.History, token);
                }

                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                var forward = await OpenAsync(metadata, moves[0], keys, model, token);
                var independent = moves.Length == 3 ? await OpenAsync(metadata, moves[2], keys, model, token) : null;
                var freeze = Batch.FreezeAsync(metadata, forward, token);
                if (independent != null)
                {
                    var receipts = await Task.WhenAll(freeze, Batch.FreezeAsync(metadata, independent, token));
                    _ = await Assert.That(receipts[0].Position.IsValid()).IsTrue();
                    _ = await Assert.That(receipts[1].Position.IsValid()).IsTrue();
                    _ = await Assert.That(model.Freeze(independent.Slot, independent.AttemptIndex)).IsTrue();
                    await CheckFrozenAsync(hosts, moves[2], independent.View.Revision, token);
                }
                else
                {
                    _ = await Assert.That((await freeze).Position.IsValid()).IsTrue();
                }

                _ = await Assert.That(model.Freeze(forward.Slot, forward.AttemptIndex)).IsTrue();
                await CheckFrozenAsync(hosts, moves[0], forward.View.Revision, token);
                await RejectReverseAsync(hosts, metadata, initial, moves[1], keys, model, token);
                await _scenario.EvidenceAsync(metadata, "reverse-refused", keys, model, token);
                metadata = await _scenario.ReplaceAsync(hosts, control, metadata, token);
                await RejectReverseAsync(hosts, metadata, initial, moves[1], keys, model, token);
                await CheckFrozenAsync(hosts, moves[0], forward.View.Revision, token);
                await _scenario.EvidenceAsync(metadata, "reverse-refused-after-election", keys, model, token);
                var reverse = await OpenAsync(metadata, moves[1], keys, model, token);
                var receipt = await Batch.FreezeAsync(metadata, reverse, token);
                _ = await Assert.That(receipt.Position.IsValid()).IsTrue();
                _ = await Assert.That(model.Freeze(reverse.Slot, reverse.AttemptIndex)).IsTrue();
                await CheckFrozenAsync(hosts, moves[1], reverse.View.Revision, token);
                await CheckFrozenAsync(hosts, moves[0], reverse.View.Revision, token);
                await PublishMoveAsync(hosts, metadata, moves[0], forward, keys, model, token);
                await ReverseAsync((hosts, control), metadata, moves, (reverse, independent), keys, model, token);
            }

            private static Move[] SelectMoves(CatalogCheckpoint view, bool independent)
            {
                var routes = view.Ranges!.Routes;
                var forward = new Move(Keys.For(0, routes[0]), routes[0], routes[1].Owner);
                var reverse = new Move(Keys.For(1, routes[1]), routes[1], routes[0].Owner);
                if (!independent)
                    return [forward, reverse];

                return [forward, reverse, new Move(Keys.For(2, routes[2]), routes[2], routes[3].Owner)];
            }

            private static Task<ParallelBatch> OpenAsync(Authority metadata, Move move, Keys[] keys, SlotRangeTrace model, CancellationToken token) =>
                Batch.BeginAsync(metadata, move.Key, move.Target, model, keys, token);

            private static async Task CheckFrozenAsync((ServerApplication App, Uri Address)[] hosts, Move move, ulong revision, CancellationToken token)
            {
                var pair = await CreateRace.FindAsync(hosts, move.Groups, null, token);
                await CreateRace.WaitForViewsAsync(pair, revision, token);
                await CursorWire.VerifyFencedAsync(pair, move.Owner.Epoch, ProbeKeys(move.Key), move.Key.History, token);
                await CreateRace.VerifyAsync(pair, ("group-frozen-" + revision, move.Owner.Epoch, move.Owner.Epoch), (null, null), move.Key.Generate("frozen-" + revision), move.Key.History, token);
            }

            private static async Task RejectReverseAsync(
                (ServerApplication App, Uri Address)[] hosts, Authority metadata, CatalogCheckpoint initial, Move reverse, Keys[] keys, SlotRangeTrace model, CancellationToken token)
            {
                var view = metadata.App.Services.Require<CatalogHostState>().Current!;
                var owner = reverse.Owner;

                // Disjoint parents may move in opposite directions in v2. A stale plan must still lose its CAS.
                var change = Batch.Proposal(view, in owner, reverse.Target);
                var current = Batch.Reserve(view, change);
                var allowed = RangeDecisionLedger.Apply(view, current.Range!, view.Revision + 1, metadata.Term);
                var id = RangeHandoffProof.Identity(view.ClusterId, change);
                _ = await Assert.That(RangeHandoffProof.Find(allowed, id)).IsNotNull();
                var refused = await metadata.Committer.CommitCatalogAsync(Batch.Reserve(initial, change), token);
                _ = await Assert.That(RangeHandoffProof.Find(refused, id)).IsNull();

                // A fresh proposal covering the already-reserved parent must fail independently of revision.
                var duplicate = Batch.Proposal(refused, keys[0].Route, owner.Owner);
                refused = await metadata.Committer.CommitCatalogAsync(Batch.Reserve(refused, duplicate), token);
                _ = await Assert.That(RangeHandoffProof.Find(refused, RangeHandoffProof.Identity(view.ClusterId, duplicate))).IsNull();
                _ = await Assert.That(model.ReserveRange(keys[0].Slot, keys[0].Slot + 1, keys[0].Route.Owner, owner.Owner, keys[0].Route.Epoch, refused.Revision)).IsFalse();
                _ = await Assert.That(model.Accepts(Batch.Project(refused, keys))).IsTrue();
                var pair = await CreateRace.FindAsync(hosts, reverse.Groups, null, token);
                await CreateRace.WaitForViewsAsync(pair, refused.Revision, token);
                await CursorWire.ReadAsync(pair.Source, owner.Epoch, Values(reverse.Key, "before"), reverse.Key.History, token);
                await CreateRace.VerifyAsync(pair, ("reverse-" + refused.Revision, owner.Epoch, owner.Epoch), (true, null), reverse.Key.Generate("reverse-" + Guid.NewGuid().ToString("N")), reverse.Key.History, token);
            }

            private async Task PublishMoveAsync(
                (ServerApplication App, Uri Address)[] hosts, Authority metadata, Move move, ParallelBatch pending, Keys[] keys, SlotRangeTrace model, CancellationToken token)
            {
                await _scenario.FinishAsync(metadata, pending, model, keys, token);
                var pair = await CreateRace.FindAsync(hosts, move.Groups, null, token);
                await VerifyActiveAsync(pair, move.Key, move.Owner.Epoch, "before", token);
                await CursorWire.WriteAsync(pair.Target, move.Owner.Epoch + 1, Values(move.Key, "target-ack"), move.Key.History, token);
            }

            private async Task ReverseAsync(
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster,
                Authority metadata,
                Move[] moves,
                (ParallelBatch Reverse, ParallelBatch? Independent) pending,
                Keys[] keys,
                SlotRangeTrace model,
                CancellationToken token)
            {
                var (hosts, control) = cluster;
                var (reverse, independent) = pending;
                await CheckFrozenAsync(hosts, moves[1], reverse.View.Revision, token);
                await _scenario.EvidenceAsync(metadata, "reverse-frozen", keys, model, token);
                var (source, _) = await CreateRace.FindAsync(hosts, moves[1].Groups, null, token);
                _ = await _scenario.ReplaceAsync(hosts, control, source, token);
                metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                await WaitForCatalogAsync(metadata, reverse.View.Revision, token);
                await CheckFrozenAsync(hosts, moves[1], reverse.View.Revision, token);
                await VerifyActiveAsync(await CreateRace.FindAsync(hosts, moves[0].Groups, null, token), keys[0], moves[0].Owner.Epoch, "target-ack", token);
                if (independent != null)
                    await CheckFrozenAsync(hosts, moves[2], reverse.View.Revision, token);
                await _scenario.EvidenceAsync(metadata, "reverse-successor", keys, model, token);
                await PublishMoveAsync(hosts, metadata, moves[1], reverse, keys, model, token);
                if (independent != null)
                    await PublishMoveAsync(hosts, metadata, moves[2], independent, keys, model, token);

                var revision = metadata.App.Services.Require<CatalogHostState>().Current!.Revision;
                foreach (var (app, _) in hosts)
                    await app.DisposeAsync();
                await control.StartAllAsync(token);
                metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(40));
                await WaitForCatalogAsync(metadata, revision, token);
                await _scenario.EvidenceAsync(metadata, "cold-restart", keys, model, token);
                foreach (var move in moves)
                {
                    var recovered = await CreateRace.FindAsync(hosts, move.Groups, null, token);
                    await VerifyActiveAsync(recovered, move.Key, move.Owner.Epoch, "target-ack", token);
                }

                await _scenario.EvidenceAsync(metadata, "verified-cold-restart", keys, model, token);
            }

            private sealed record Move(Keys Key, RangeRoute Owner, Guid Target)
            {
                internal (string Source, string Target) Groups => (Owner.Owner.ToString("N"), Target.ToString("N"));
            }
        }
    }
}
