using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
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
                await state.WaitUntilAsync(static value => value.Current?.Slots != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
                var initial = state.Current!;
                var moves = SelectMoves(initial.Slots!, hosts.Length == 5);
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
                var freeze = CursorWire.SendPeerAsync(metadata, forward, HandoffPeerStep.Freeze, token);
                if (independent != null)
                {
                    var receipts = await Task.WhenAll(freeze, CursorWire.SendPeerAsync(metadata, independent, HandoffPeerStep.Freeze, token));
                    _ = await Assert.That(receipts[0].Position).IsNotNull();
                    _ = await Assert.That(receipts[1].Position).IsNotNull();
                    _ = await Assert.That(model.Freeze(independent.Intent.Slot, independent.Intent.AttemptIndex)).IsTrue();
                    await CheckFrozenAsync(hosts, moves[2], independent.View.Revision, token);
                }
                else
                {
                    _ = await Assert.That((await freeze).Position).IsNotNull();
                }

                _ = await Assert.That(model.Freeze(forward.Intent.Slot, forward.Intent.AttemptIndex)).IsTrue();
                await CheckFrozenAsync(hosts, moves[0], forward.View.Revision, token);
                await RejectReverseAsync(hosts, metadata, moves[1], keys, model, token);
                await _scenario.EvidenceAsync(metadata, "reverse-refused", keys, model, token);
                metadata = await _scenario.ReplaceAsync(hosts, control, metadata, token);
                await RejectReverseAsync(hosts, metadata, moves[1], keys, model, token);
                await CheckFrozenAsync(hosts, moves[0], forward.View.Revision, token);
                await _scenario.EvidenceAsync(metadata, "reverse-refused-after-election", keys, model, token);
                await PublishMoveAsync(hosts, metadata, moves[0], forward, keys, model, token);
                await ReverseAsync((hosts, control), metadata, moves, independent, keys, model, token);
            }

            private static Move[] SelectMoves(CatalogSlotMap slots, bool independent)
            {
                var a = slots.Ranges[0];
                var b = slots.Ranges[1];
                var forward = new Move(SelectKey(in a), a, b.GroupId);
                var reverse = new Move(SelectKey(in b), b, a.GroupId);
                if (!independent)
                    return [forward, reverse];

                var c = slots.Ranges[2];
                var d = slots.Ranges[3];
                return [forward, reverse, new Move(SelectKey(in c), c, d.GroupId)];
            }

            private static Keys SelectKey(in CatalogSlotRange owner)
            {
                for (var i = 0; i < 200_000; i++)
                {
                    var tag = $"{{group-slot-{i}}}";
                    var slot = RedisHashSlot.GetSlot(tag);
                    if (slot >= owner.Start && slot < owner.End)
                        return new Keys(slot, "native" + tag, "resp" + tag, "missing" + tag);
                }

                throw new InvalidOperationException("No key found for the selected group.");
            }

            private static Task<CursorHandoff.PendingBatch> OpenAsync(Authority metadata, Move move, Keys[] keys, SlotRangeTrace model, CancellationToken token)
            {
                var slot = move.Key.Slot;
                return BeginAsync(metadata, (slot, new CatalogTransferRange(slot, slot + 1)), move.Owner, move.Target, model, keys, token);
            }

            private static async Task CheckFrozenAsync((ServerApplication App, Uri Address)[] hosts, Move move, ulong revision, CancellationToken token)
            {
                var pair = await CreateRace.FindAsync(hosts, move.Groups, null, token);
                await CreateRace.WaitForViewsAsync(pair, revision, token);
                await CursorWire.VerifyFencedAsync(pair, move.Owner.Epoch, ProbeKeys(move.Key), move.Key.History, token);
                await CreateRace.VerifyAsync(pair, ("group-frozen-" + revision, move.Owner.Epoch, move.Owner.Epoch), (null, null), move.Key.Native[6..], move.Key.History, token);
            }

            private static async Task RejectReverseAsync(
                (ServerApplication App, Uri Address)[] hosts, Authority metadata, Move reverse, Keys[] keys, SlotRangeTrace model, CancellationToken token)
            {
                var view = metadata.App.Services.Require<CatalogHostState>().Current!;
                var slot = reverse.Key.Slot;
                var owner = reverse.Owner;
                var command = new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, reverse.Target, owner.Epoch, Range: new CatalogTransferRange(slot, slot + 1));
                var refused = await metadata.Committer.CommitCatalogAsync(Command(view.ClusterId, command), token);
                _ = await Assert.That(model.Reserve(slot, slot + 1, owner.GroupId, reverse.Target, owner.Epoch, refused.Revision)).IsFalse();
                _ = await Assert.That(CatalogTransferLedger.Find(refused.Transfers, slot)).IsNull();
                _ = await Assert.That(model.Accepts(Project(refused, keys))).IsTrue();
                var pair = await CreateRace.FindAsync(hosts, reverse.Groups, null, token);
                await CreateRace.WaitForViewsAsync(pair, refused.Revision, token);
                await CursorWire.ReadAsync(pair.Source, owner.Epoch, Values(reverse.Key, "before"), reverse.Key.History, token);
                await CreateRace.VerifyAsync(pair, ("reverse-" + refused.Revision, owner.Epoch, owner.Epoch), (true, null), reverse.Key.Native[6..], reverse.Key.History, token);
            }

            private async Task PublishMoveAsync(
                (ServerApplication App, Uri Address)[] hosts, Authority metadata, Move move, CursorHandoff.PendingBatch pending, Keys[] keys, SlotRangeTrace model, CancellationToken token)
            {
                await _scenario.FinishAsync(metadata, pending, model, keys, token);
                var pair = await CreateRace.FindAsync(hosts, move.Groups, null, token);
                await VerifyActiveAsync(pair, move.Key, move.Owner.Epoch, "before", token);
                await CursorWire.WriteAsync(pair.Target, move.Owner.Epoch + 1, Values(move.Key, "target-ack"), move.Key.History, token);
            }

            private async Task ReverseAsync(
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster, Authority metadata, Move[] moves, CursorHandoff.PendingBatch? independent, Keys[] keys, SlotRangeTrace model, CancellationToken token)
            {
                var (hosts, control) = cluster;
                var reverse = await OpenAsync(metadata, moves[1], keys, model, token);
                var receipt = await CursorWire.SendPeerAsync(metadata, reverse, HandoffPeerStep.Freeze, token);
                _ = await Assert.That(receipt.Position).IsNotNull();
                _ = await Assert.That(model.Freeze(reverse.Intent.Slot, reverse.Intent.AttemptIndex)).IsTrue();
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

            private sealed record Move(Keys Key, CatalogSlotRange Owner, Guid Target)
            {
                internal (string Source, string Target) Groups => (Owner.GroupId.ToString("N"), Target.ToString("N"));
            }
        }
    }
}
