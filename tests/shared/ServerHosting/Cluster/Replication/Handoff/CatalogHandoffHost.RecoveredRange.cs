using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal sealed partial class ParallelSlots
    {
        private static class RecoveredRange
        {
            internal static async Task RejectStaleMapAsync(
                Authority metadata,
                (ServerApplication App, Uri Address)[] hosts,
                ParallelBatch held,
                ParallelBatch moving,
                Keys key,
                CancellationToken token)
            {
                var intent = held.Intent;
                var current = metadata.App.Services.Require<CatalogHostState>().Current!;
                var moved = RangeHandoffProof.Find(current, moving.Intent)!;
                var duplicate = await ReadActivationAsync(metadata, moved.Published, moving.Intent, token);
                var replay = await metadata.Committer.CommitCatalogAsync(duplicate, token);
                await VerifyMapAsync(replay, moving, held, current.Ranges!.Revision);
                var obsolete = new CatalogLogCommand(
                    CatalogLogCommand.RangeVersion,
                    current.ClusterId,
                    0,
                    0,
                    CatalogOperation.Range,
                    null,
                    null,
                    null,
                    Range: new RangeCatalogCommand(
                        RangeCatalogAction.Initial,
                        replay.Revision,
                        Owners: [intent.Parent.Owner, intent.Target],
                        Ids: [Guid.NewGuid(), Guid.NewGuid()]));
                var after = await metadata.Committer.CommitCatalogAsync(obsolete, token);
                await VerifyMapAsync(after, moving, held, current.Ranges.Revision);
                var later = Batch.Proposal(after, intent.Parent, intent.Target) with { Plan = intent.Plan };
                var refused = await metadata.Committer.CommitCatalogAsync(Batch.Reserve(after, later), token);
                await VerifyMapAsync(refused, moving, held, current.Ranges.Revision);

                var pair = await CreateRace.FindAsync(hosts, (intent.Parent.Owner.ToString("N"), intent.Target.ToString("N")), null, token);
                await CreateRace.WaitForViewsAsync(pair, refused.Revision, token);
                await CursorWire.VerifyFencedAsync(pair, intent.Parent.Epoch, ProbeKeys(key), key.History, token);
                await using var client = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(pair.Source.App), token);
                var result = await client.SendAsync(token, "GET", key.Resp);
                _ = await Assert.That(result?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true).IsTrue().Because(result ?? "<null>");
            }

            private static async Task<CatalogLogCommand> ReadActivationAsync(Authority metadata, ulong index, RangeTransferIdentity moved, CancellationToken token)
            {
                _ = await Assert.That(metadata.Committer.Registry.TryGetLog(CatalogLogCommand.GroupId, out var log)).IsTrue();
                var read = await log!.ReadEntriesAsync(index, 1, token);
                _ = await Assert.That(read.Retained && read.CommitIndex >= index).IsTrue();
                var entry = await Assert.That(read.Entries).HasSingleItem();
                _ = await Assert.That(entry.LogIndex).IsEqualTo(index);
                var command = CatalogLogCodec.Decode(in entry);
                _ = await Assert.That(command.Range!.Action).IsEqualTo(RangeCatalogAction.Publish);
                _ = await Assert.That(RangeHandoffProof.Identity(command.ClusterId, command.Range.Change!)).IsEqualTo(moved);
                return command with { Term = 0, Index = 0 };
            }

            private static async Task VerifyMapAsync(CatalogCheckpoint state, ParallelBatch moved, ParallelBatch held, ulong revision)
            {
                var ranges = state.Ranges!;
                _ = await Assert.That(ranges.Revision).IsEqualTo(revision);
                var restored = RangeHandoffProof.Find(state, held.Intent)!;
                _ = await Assert.That(restored.Change.SameAs(held.Proof.Change)).IsTrue();
                _ = await Assert.That(restored with { Change = held.Proof.Change }).IsEqualTo(held.Proof);
                var published = RangeHandoffProof.Find(state, moved.Intent)!;
                _ = await Assert.That(published.Published).IsEqualTo(revision);
                _ = await Assert.That(published.Released).IsGreaterThan(0UL);
                _ = await Assert.That(published.Aborted).IsFalse();
                var initial = held.View.Ranges!.Routes;
                _ = await Assert.That(ranges.Routes.Length).IsEqualTo(initial.Length);
                for (var slot = 0; slot < initial.Length; slot++)
                {
                    var expected = slot == moved.Slot ? moved.Proof.Change.Successors[0] : initial[slot];
                    _ = await Assert.That(ranges.Routes[slot]).IsEqualTo(expected);
                }
            }
        }
    }
}
