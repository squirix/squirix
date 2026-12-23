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
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Rejects mixed activation proofs from two sealed transfers after a target election.</summary>
    /// <param name="replicas">Voting replicas per data group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(180_000)]
    public Task ParallelProofsSurviveLeaderChanges(int replicas, CancellationToken token) =>
        ParallelSlots.VerifyAsync(replicas, false, false, ParallelSchedule.Proofs, token);

    private sealed partial class ParallelSlots
    {
        private sealed class MixedProofs
        {
            private readonly ParallelSlots _scenario;

            internal MixedProofs(ParallelSlots scenario)
            {
                _scenario = scenario;
            }

            internal async Task RunAsync(
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster, Authority metadata, ParallelBatch first, ParallelBatch second, Keys[] keys, SlotRangeTrace model, CancellationToken token)
            {
                var (hosts, control) = cluster;
                var intent = first.Intent;
                var groups = (Source: intent.Parent.Owner.ToString("N"), Target: intent.Target.ToString("N"));
                var pair = await CreateRace.FindAsync(hosts, groups, null, token);
                var a = await SealAsync(metadata, first, token);
                var b = await SealAsync(metadata, second, token);
                _ = await Assert.That(a.Freeze).IsNotEqualTo(b.Freeze);
                _ = await Assert.That(a.Position).IsNotEqualTo(b.Position);
                _ = await Assert.That(a.Digest).IsNotEqualTo(b.Digest);
                await _scenario.EvidenceAsync(metadata, "both-sealed", keys, model, token);
                _ = await _scenario.ReplaceAsync(hosts, control, pair.Target, token);
                metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                await WaitForCatalogAsync(metadata, second.View.Revision, token);
                await _scenario.DecideAsync(metadata, first, model, keys, token);
                pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await RejectMixedAsync(metadata, pair, first, (a, b), keys[0], token);
                await CursorWire.VerifyFencedAsync(pair, intent.Parent.Epoch, ProbeKeys(keys[1]), keys[1].History, token);
                await _scenario.EvidenceAsync(metadata, "mixed-proofs-refused", keys, model, token);
                await _scenario.PublishAsync(metadata, first, model, keys, token);
                await VerifyActiveAsync(pair, keys[0], intent.Parent.Epoch, "before", token);
                await CursorWire.WriteAsync(pair.Target, intent.Parent.Epoch + 1, Values(keys[0], "target-ack"), keys[0].History, token);
                await _scenario.DecideAsync(metadata, second, model, keys, token);
                await RejectMixedAsync(metadata, pair, second, (b, a), keys[1], token);
                await _scenario.EvidenceAsync(metadata, "stale-proofs-refused", keys, model, token);
                await _scenario.PublishAsync(metadata, second, model, keys, token);
                await VerifyActiveAsync(pair, keys[1], intent.Parent.Epoch, "before", token);
                await CursorWire.WriteAsync(pair.Target, intent.Parent.Epoch + 1, Values(keys[1], "target-ack"), keys[1].History, token);
                await CursorWire.WriteAsync(pair.Source, keys[2].Route.Epoch, Values(keys[2], "control-ack"), keys[2].History, token);
                var revision = metadata.App.Services.Require<CatalogHostState>().Current!.Revision;
                await _scenario.ColdRestartAsync(cluster, revision, groups, keys, model, intent.Parent.Epoch, token);
            }

            private static async Task<RangeTransferRecord> SealAsync(Authority metadata, ParallelBatch pending, CancellationToken token)
            {
                var freeze = await Batch.FreezeAsync(metadata, pending, token);
                var target = await Batch.AdvanceAsync(metadata, pending, CursorHandoff.CursorCut.Sealed, token);
                _ = await Assert.That(target!.Sequence).IsEqualTo(1);
                _ = await Assert.That(target.Freeze).IsEqualTo(freeze.Position);
                _ = await Assert.That(target.Identity).IsEqualTo(pending.Intent);
                _ = await Assert.That(target.Seal).IsEqualTo(target.Position);
                var services = metadata.App.Services;
                var peers = ConnectParticipants(services).RangePeers(services.Require<CatalogHostState>(), services.Require<ReplicaGroupCommitters>(), null);
                await using var stream = await peers.ExportAsync(freeze, token);
                var source = await RangeTransferChunks.SendAsync(
                    freeze,
                    stream,
                    stream.Length,
                    static (_, _, _, _) => ValueTask.CompletedTask,
                    token);
                _ = await Assert.That((target.Sequence, target.Digest)).IsEqualTo((source.Count, source.Digest));
                return target;
            }

            private static async Task RejectMixedAsync(
                Authority metadata, (Authority Source, Authority Target) pair, ParallelBatch pending, (RangeTransferRecord Own, RangeTransferRecord Other) proofs, Keys key, CancellationToken token)
            {
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                var view = catalog.Current!;
                var batch = RangeHandoffProof.Find(view, pending.Intent)!;
                var (own, other) = proofs;
                _ = await Assert.That(batch.Decision).IsGreaterThan(0UL);
                _ = await Assert.That((batch.Barrier!.Value, batch.Ready!.Value, batch.Digest)).IsEqualTo((own.Freeze, own.Position, own.Digest));
                await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
                var handler = pair.Target.App.Services.Require<IRangeHandoffHandler>();
                RangeTransferRecord[] mixed =
                [
                    own with { Freeze = other.Freeze },
                    own with { Position = other.Position },
                    own with { Digest = other.Digest },
                    other,
                ];
                foreach (var proof in mixed)
                {
                    var record = new RangeTransferRecord(
                        pending.Intent,
                        default,
                        RangeTransferStep.Activate,
                        proof.Freeze,
                        1,
                        proof.Digest,
                        Seal: proof.Position,
                        Decision: new(batch.Decision, batch.DecisionTerm));
                    var request = new RangePeerFrame
                    {
                        Action = RangePeerAction.Append,
                        Identity = pending.Intent,
                        Group = pending.Intent.Target,
                        Record = record,
                        Term = pair.Target.Term,
                    };
                    _ = await Assert.That(request.IsRequest()).IsTrue();
                    _ = await Assert.That(await handler.ExecuteRangeAsync(catalog.LocalNodeId, request, token)).IsNull();
                    await CursorWire.VerifyFencedAsync(pair, pending.Intent.Parent.Epoch, ProbeKeys(key), key.History, token);
                }

                _ = await Assert.That(RangeHandoffProof.Find(catalog.Current, pending.Intent)).IsEqualTo(batch);
            }
        }
    }
}
