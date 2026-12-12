using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private sealed partial class ParallelSlots
    {
        private static class RecoveredRange
        {
            internal static async Task RejectStaleMapAsync(
                Authority metadata, (ServerApplication App, Uri Address)[] hosts, CursorHandoff.PendingBatch held, CursorHandoff.PendingBatch moving, Keys key, CancellationToken token)
            {
                var intent = held.Intent;
                var initial = held.View.Slots!;
                var owners = ImmutableArray.CreateBuilder<Guid>(initial.Ranges.Length);
                foreach (var range in initial.Ranges)
                    owners.Add(range.GroupId);
                var obsolete = new CatalogLogCommand(
                    CatalogLogCommand.CurrentVersion, held.View.ClusterId, 0, 0, CatalogOperation.PublishSlots, null, null, null, InitialOwners: owners.MoveToImmutable());
                var original = CatalogTransferLedger.Find(held.View.Transfers, intent.Slot)!;
                var current = metadata.App.Services.Require<CatalogHostState>().Current!;
                var duplicate = await ReadActivationAsync(metadata, current.Slots!.Revision, moving.Intent, token);
                var replay = await metadata.Committer.CommitCatalogAsync(Command(current.ClusterId, duplicate), token);
                await VerifyMapAsync(initial, replay, moving.Intent, original, current.Slots.Revision);
                var after = await metadata.Committer.CommitCatalogAsync(obsolete, token);
                await VerifyMapAsync(initial, after, moving.Intent, original, current.Slots.Revision);
                var later = new CatalogTransferCommand(
                    CatalogTransferAction.BeginBatch, intent.Slot, intent.ClaimIndex, 0, Upper: HandoffBoundary.FromKey("default", "later"u8), CursorIndex: original.CursorIndex);
                var refused = await metadata.Committer.CommitCatalogAsync(Command(after.ClusterId, later), token);
                await VerifyMapAsync(initial, refused, moving.Intent, original, current.Slots.Revision);

                var pair = await CreateRace.FindAsync(hosts, (intent.Source.ToString("N"), intent.Target.ToString("N")), null, token);
                await CreateRace.WaitForViewsAsync(pair, refused.Revision, token);
                await CursorWire.VerifyFencedAsync(pair, intent.Epoch, ProbeKeys(key), key.History, token);
                await using var client = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(pair.Source.App), token);
                var result = await client.SendAsync(token, "GET", key.Resp);
                _ = await Assert.That(result?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true).IsTrue().Because(result ?? "<null>");
            }

            private static async Task<CatalogTransferCommand> ReadActivationAsync(Authority metadata, ulong index, HandoffInterval moved, CancellationToken token)
            {
                _ = await Assert.That(metadata.Committer.Registry.TryGetLog(CatalogLogCommand.GroupId, out var log)).IsTrue();
                var read = await log!.ReadEntriesAsync(index, 1, token);
                _ = await Assert.That(read.Retained && read.CommitIndex >= index).IsTrue();
                var entry = await Assert.That(read.Entries).HasSingleItem();
                _ = await Assert.That(entry.LogIndex).IsEqualTo(index);
                var command = CatalogLogCodec.Decode(in entry).Transfer!;
                _ = await Assert.That(command.Action).IsEqualTo(CatalogTransferAction.ObserveActivation);
                _ = await Assert.That((command.Slot, command.ClaimIndex, command.AttemptIndex)).IsEqualTo((moved.Slot, moved.ClaimIndex, moved.AttemptIndex));
                return command;
            }

            private static async Task VerifyMapAsync(
                CatalogSlotMap initial, CatalogCheckpoint state, HandoffInterval moved, CatalogTransferClaim held, ulong revision)
            {
                var slots = state.Slots!;
                _ = await Assert.That(slots.Revision).IsEqualTo(revision);
                _ = await Assert.That(CatalogTransferLedger.Find(state.Transfers, held.Slot)).IsEqualTo(held);
                _ = await Assert.That(CatalogTransferLedger.Find(state.Transfers, moved.Slot)).IsNull();
                for (var slot = 0; slot < RedisHashSlot.Count; slot++)
                {
                    var old = initial.Find(slot);
                    var expected = slot == moved.Slot ? (moved.Target, moved.Epoch + 1) : (old.GroupId, old.Epoch);
                    var owner = slots.Find(slot);
                    if ((owner.GroupId, owner.Epoch) != expected)
                        throw new InvalidOperationException($"Slot {slot} expected {expected}, observed {owner}.");
                }
            }
        }
    }
}
