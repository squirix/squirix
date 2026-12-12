using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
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
                ((ServerApplication App, Uri Address)[] Hosts, CursorHosts Control) cluster, Authority metadata, CursorHandoff.PendingBatch first, CursorHandoff.PendingBatch second, Keys[] keys, SlotRangeTrace model, CancellationToken token)
            {
                var (hosts, control) = cluster;
                var intent = first.Intent;
                var groups = (Source: intent.Source.ToString("N"), Target: intent.Target.ToString("N"));
                var pair = await CreateRace.FindAsync(hosts, groups, null, token);
                var a = await SealAsync(metadata, first, token);
                var b = await SealAsync(metadata, second, token);
                _ = await Assert.That(a.Freeze).IsNotEqualTo(b.Freeze);
                _ = await Assert.That(a.Ready).IsNotEqualTo(b.Ready);
                _ = await Assert.That(a.ManifestDigest).IsNotEqualTo(b.ManifestDigest);
                await _scenario.EvidenceAsync(metadata, "both-sealed", keys, model, token);
                _ = await _scenario.ReplaceAsync(hosts, control, pair.Target, token);
                metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                await WaitForCatalogAsync(metadata, second.View.Revision, token);
                await _scenario.DecideAsync(metadata, first, model, keys, token);
                pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await RejectMixedAsync(metadata, pair, first, (a, b), keys[0], token);
                await CursorWire.VerifyFencedAsync(pair, intent.Epoch, ProbeKeys(keys[1]), keys[1].History, token);
                await _scenario.EvidenceAsync(metadata, "mixed-proofs-refused", keys, model, token);
                await _scenario.PublishAsync(metadata, first, model, keys, token);
                await VerifyActiveAsync(pair, keys[0], intent.Epoch, "before", token);
                await CursorWire.WriteAsync(pair.Target, intent.Epoch + 1, Values(keys[0], "target-ack"), keys[0].History, token);
                await _scenario.DecideAsync(metadata, second, model, keys, token);
                await RejectMixedAsync(metadata, pair, second, (b, a), keys[1], token);
                await _scenario.EvidenceAsync(metadata, "stale-proofs-refused", keys, model, token);
                await _scenario.PublishAsync(metadata, second, model, keys, token);
                await VerifyActiveAsync(pair, keys[1], intent.Epoch, "before", token);
                await CursorWire.WriteAsync(pair.Target, intent.Epoch + 1, Values(keys[1], "target-ack"), keys[1].History, token);
                await CursorWire.WriteAsync(pair.Source, intent.Epoch, Values(keys[2], "control-ack"), keys[2].History, token);
                var revision = metadata.App.Services.Require<CatalogHostState>().Current!.Revision;
                await _scenario.ColdRestartAsync(cluster, revision, groups, keys, model, intent.Epoch, token);
            }

            private static async Task<CatalogTransferDecision> SealAsync(Authority metadata, CursorHandoff.PendingBatch pending, CancellationToken token)
            {
                var freeze = await CursorWire.SendPeerAsync(metadata, pending, HandoffPeerStep.Freeze, token);
                var source = await CursorWire.SendPeerAsync(metadata, pending, HandoffPeerStep.Capture, token, freeze.Position);
                _ = await Assert.That(source.Chunks).IsEqualTo(1);
                var chunk = await CursorWire.SendPeerAsync(metadata, pending, HandoffPeerStep.ReadChunk, token, source: source);
                _ = await CursorWire.SendPeerAsync(metadata, pending, HandoffPeerStep.StageChunk, token, freeze.Position, bytes: chunk.Bytes);
                var target = await CursorWire.SendPeerAsync(metadata, pending, HandoffPeerStep.SealTarget, token, source: source);
                _ = await Assert.That(target.Freeze).IsEqualTo(freeze.Position);
                _ = await Assert.That(target.Digest).IsEqualTo(source.Digest);
                return new CatalogTransferDecision(freeze.Position!.Value, target.Ready!.Value, target.Digest!);
            }

            private static async Task RejectMixedAsync(
                Authority metadata, (Authority Source, Authority Target) pair, CursorHandoff.PendingBatch pending, (CatalogTransferDecision Own, CatalogTransferDecision Other) proofs, Keys key, CancellationToken token)
            {
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                var view = catalog.Current!;
                var batch = CatalogTransferLedger.Find(view.Transfers, key.Slot)!.Batch!;
                var (own, other) = proofs;
                _ = await Assert.That(batch.Decision).IsEqualTo(own);
                await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
                var handler = pair.Target.App.Services.Require<IHandoffPeerHandler>();
                CatalogTransferDecision[] mixed =
                [
                    own with { Freeze = other.Freeze },
                    own with { Ready = other.Ready },
                    own with { ManifestDigest = other.ManifestDigest },
                    other,
                ];
                foreach (var proof in mixed)
                {
                    var request = new HandoffPeerRequest
                    {
                        Cluster = view.ClusterId,
                        Intent = pending.Intent,
                        Step = HandoffPeerStep.Activate,
                        Freeze = proof.Freeze,
                        Ready = proof.Ready,
                        Digest = proof.ManifestDigest,
                        Sequence = 1,
                        Decision = batch.DecisionIndex,
                    };
                    _ = await Assert.That(await handler.ExecuteAsync(catalog.LocalNodeId, request, token)).IsNull();
                    await CursorWire.VerifyFencedAsync(pair, pending.Intent.Epoch, ProbeKeys(key), key.History, token);
                }

                _ = await Assert.That(CatalogTransferLedger.Find(catalog.Current!.Transfers, key.Slot)!.Batch).IsEqualTo(batch);
            }
        }
    }
}
