using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private static partial class CompetingDecision
    {
        internal static async Task VerifyDefaultFenceAsync((Authority Source, Authority Target) pair, ulong epoch, CancellationToken token)
        {
            await DynamicMinorityNativeProbe.VerifyAsync(pair.Source.Address, (pair.Source.Committer.GroupId, epoch, pair.Source.Term), "default", [Key], token);
            await DynamicMinorityNativeProbe.VerifyAsync(pair.Target.Address, (pair.Target.Committer.GroupId, epoch, pair.Target.Term), "default", [Key], token);
        }

        private static async Task VerifyDelayedInvalidationAsync(
            Authority metadata, (ServerApplication App, Uri Address)[] hosts, CatalogCheckpoint view, CancellationToken token)
        {
            var claim = view.Transfers[0];
            var batch = claim.Batch!;
            var intent = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, batch.AttemptIndex, claim.Cursor, batch.Upper);
            var pair = await CreateRace.FindAsync(hosts, (claim.Source.ToString("N"), claim.Target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
            var authority = pair.Source.Committer.Applier.SourceAuthority!;
            _ = await Assert.That(authority.Read(claim.Slot)?.Frozen?.Intent).IsEqualTo(intent);
            var sender = metadata.App.Services.Require<CatalogHostState>().LocalNodeId;
            var source = pair.Source.App.Services.Require<IHandoffPeerHandler>();
            var late = new HandoffPeerRequest { Cluster = view.ClusterId, Intent = intent, Step = HandoffPeerStep.Freeze };
            var inspect = new HandoffPeerRequest { Cluster = view.ClusterId, Intent = intent, Step = HandoffPeerStep.InspectTarget };
            var peer = ConnectParticipants(metadata.App.Services);
            var sealedTarget = await SendUntilReplyAsync(peer, view.Groups!, inspect, token);
            _ = await Assert.That(sealedTarget.Ready).IsNotNull();
            await VerifyDefaultFenceAsync(pair, claim.Epoch, token);

            var invalidate = new HandoffPeerRequest { Cluster = view.ClusterId, Intent = intent, Step = HandoffPeerStep.AbortTarget, Decision = batch.DecisionIndex };
            _ = await Assert.That((await SendUntilReplyAsync(peer, view.Groups!, invalidate, token)).Position).IsNotNull();
            _ = await Assert.That(authority.Read(claim.Slot)?.Frozen?.Intent).IsEqualTo(intent);
            await VerifyDefaultFenceAsync(pair, claim.Epoch, token);
            var thaw = new HandoffPeerRequest { Cluster = view.ClusterId, Intent = intent, Step = HandoffPeerStep.AbortSource, Decision = batch.DecisionIndex };
            _ = await Assert.That((await SendUntilReplyAsync(peer, view.Groups!, thaw, token)).Position).IsNotNull();
            var marker = authority.Read(claim.Slot)!;
            _ = await Assert.That(marker.Frozen).IsNull();
            _ = await Assert.That(marker.AttemptIndex).IsEqualTo(intent.AttemptIndex);
            _ = await Assert.That(await source.ExecuteAsync(sender, late, token)).IsNull();
            _ = await Assert.That(authority.Read(claim.Slot)).IsEqualTo(marker);
            await VerifyValueAsync(pair.Source.Address, Key, "catalog-ready", token);
        }

        private static async Task VerifyResizedProofAsync(
            Authority metadata, (ServerApplication App, Uri Address)[] hosts, CatalogTransferDecision previous, HandoffBoundary boundary, CancellationToken token)
        {
            var decided = await AdvanceAsync(metadata, CatalogTransferAction.Decide, token);
            var claim = decided.Transfers[0];
            var batch = claim.Batch!;
            _ = await Assert.That(batch.Upper).IsEqualTo(boundary);
            var current = batch.Decision!;
            _ = await Assert.That(current.Freeze).IsNotEqualTo(previous.Freeze);
            _ = await Assert.That(current.Ready).IsNotEqualTo(previous.Ready);
            var pair = await CreateRace.FindAsync(hosts, (claim.Source.ToString("N"), claim.Target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, decided.Revision, token);
            var handler = pair.Target.App.Services.Require<IHandoffPeerHandler>();
            var sender = metadata.App.Services.Require<CatalogHostState>().LocalNodeId;
            var intent = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, batch.AttemptIndex, claim.Cursor, boundary);
            _ = await Assert.That(pair.Target.Committer.Registry.TryGetLog(pair.Target.Committer.GroupId, out var log)).IsTrue();
            var stage = await log!.ReadTargetStageAsync(claim.Slot, current.Ready.Index, token);
            _ = await Assert.That(stage).IsNotNull();
            _ = await Assert.That(stage!.Intent).IsEqualTo(intent);
            _ = await Assert.That(stage.SourceFreeze).IsEqualTo(current.Freeze);
            _ = await Assert.That(stage.Ready).IsEqualTo(current.Ready);
            _ = await Assert.That(stage.Digest).IsEqualTo(current.ManifestDigest);
            _ = await Assert.That(stage.ChunkCount).IsGreaterThan(0);
            CatalogTransferDecision[] mixed =
            [
                current with { Freeze = previous.Freeze },
                current with { Ready = previous.Ready },
                current with { Ready = current.Ready with { Term = current.Ready.Term + 1 } },
                current with { Freeze = current.Freeze with { Term = current.Freeze.Term + 1 } },
                previous,
            ];
            foreach (var proof in mixed)
            {
                var activate = new HandoffPeerRequest
                {
                    Cluster = decided.ClusterId,
                    Intent = intent,
                    Step = HandoffPeerStep.Activate,
                    Freeze = proof.Freeze,
                    Ready = proof.Ready,
                    Digest = proof.ManifestDigest,
                    Sequence = stage.ChunkCount,
                    Decision = batch.DecisionIndex,
                };
                _ = await Assert.That(await handler.ExecuteAsync(sender, activate, token)).IsNull();
            }

            await VerifyDefaultFenceAsync(pair, claim.Epoch, token);
            var abort = new CatalogTransferCommand(CatalogTransferAction.AbortBatch, claim.Slot, claim.ClaimIndex, batch.AttemptIndex);
            var unchanged = await metadata.Committer.CommitCatalogAsync(Command(decided.ClusterId, abort), token);
            _ = await Assert.That(unchanged.Transfers[0]).IsEqualTo(claim);
        }
    }
}
