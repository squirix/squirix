using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private enum RestartPoint
    {
        None = 0,
        Activated = 1,
        SealingLeader = 2,
    }

    /// <summary>Activates from surviving target WALs after the sealing volume disappears and the source loses quorum.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(120_000)]
    public Task DecidedTargetSurvivesSealingVolumeLoss(CancellationToken token) =>
        RunHandoffAsync(default, token, new ReplicaNetworkFaults(), restart: RestartPoint.SealingLeader);

    private static partial class FullRestart
    {
        internal static async Task LoseSealingLeaderAsync(
            (ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, Action<Uri> park, CancellationToken token)
        {
            var paused = await PauseAsync(hosts, true, token);
            var claim = paused.Claim;
            var group = claim.Target.ToString("N");
            var original = await FindLeaderAsync(hosts, group, null, token);
            _ = await Assert.That(original.Term).IsEqualTo(claim.Batch!.Decision!.Ready.Term);
            var baseline = await ReadSealedAsync(original, claim, token);
            await original.App.DisposeAsync();
            park(original.Address);
            var live = Array.FindAll(hosts, host => host.App != original.App);
            _ = await Assert.That(live.Length).IsEqualTo(2);
            var target = await FindLeaderAsync(live, group, null, token, TimeSpan.FromSeconds(25));
            _ = await Assert.That(target.Term).IsGreaterThan(original.Term);
            var metadata = await FindLeaderAsync(live, CatalogLogCommand.GroupId, null, token, TimeSpan.FromSeconds(25));
            var source = await FindLeaderAsync(live, claim.Source.ToString("N"), null, token);
            var left = live[0].App.Services.Require<CatalogHostState>().LocalNodeId;
            var right = live[1].App.Services.Require<CatalogHostState>().LocalNodeId;
            foreach (var leader in new[] { metadata, target, source })
                await VerifySurvivorsAsync(leader, left, right, paused.Revision, token);

            var restored = await ReadSealedAsync(target, claim, token);
            _ = await Assert.That(restored.Bytes.Span.SequenceEqual(baseline.Bytes.Span)).IsTrue();
            _ = await Assert.That(restored.Receipt.OperationId).IsEqualTo(baseline.Receipt.OperationId);
            var sourceGroup = source.Committer.GroupId;
            network.CutDataVoters(sourceGroup, left, right);
            HandoffLogPosition applied;
            try
            {
                var first = live[0].App.Services.Require<ReplicaGroupCommitters>();
                var second = live[1].App.Services.Require<ReplicaGroupCommitters>();
                await (first, second, sourceGroup).WaitUntilAsync(
                    static state => state.first.FindAuthorized(state.sourceGroup) == null && state.second.FindAuthorized(state.sourceGroup) == null,
                    TimeSpan.FromSeconds(15),
                    TimeProvider.System,
                    token);
                applied = await ActivateWithoutSourceAsync(metadata, target, claim, restored, token);
            }
            finally
            {
                network.RestoreDataVoters();
            }

            await VerifyRecoveryAsync(metadata, target, paused, baseline, applied, token);
        }

        private static async Task VerifySurvivorsAsync(Authority leader, string left, string right, ulong revision, CancellationToken token)
        {
            await WaitForCatalogAsync(leader, revision, token);
            await leader.Committer.ConfirmReadAsync(token);
            _ = await Assert.That(leader.Committer.Registry.TryGetLog(leader.Committer.GroupId, out var log)).IsTrue();
            var voting = (await log!.GetStatusAsync(token)).VotingConfiguration!;
            _ = await Assert.That(voting.CanVote(left) && voting.CanVote(right)).IsTrue();
            var mask = (1UL << voting.Members.IndexOf(left)) | (1UL << voting.Members.IndexOf(right));
            _ = await Assert.That(voting.Voting.HasQuorum(mask)).IsTrue();
        }

        private static async Task<SealedEvidence> ReadSealedAsync(Authority target, CatalogTransferClaim claim, CancellationToken token)
        {
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var status = await log!.GetStatusAsync(token);
            var stage = (await log.ReadTargetStageAsync(claim.Slot, status.CommitIndex, token))!;
            var decision = claim.Batch!.Decision!;
            _ = await Assert.That(claim.Names(stage.Intent)).IsTrue();
            _ = await Assert.That(stage.IsTerminal).IsFalse();
            _ = await Assert.That(stage.ChunkCount).IsEqualTo(1);
            _ = await Assert.That(stage.Ready).IsEqualTo(decision.Ready);
            _ = await Assert.That(stage.SourceFreeze).IsEqualTo(decision.Freeze);
            _ = await Assert.That(stage.Digest).IsEqualTo(decision.ManifestDigest);
            var digestOnly = new ReplicaHandoffImageReader(log, stage with { ChunkIndexes = [] });
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(digestOnly.ValidateAsync(token), TimeSpan.FromSeconds(3), TimeProvider.System, token);
            var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(log, stage, 0, token);
            var reader = new ReplicaHandoffImageReader(log, stage);
            while (await reader.ReadAsync(token) is { } item)
            {
                if (item.Outcome is { } outcome && string.Equals(Encoding.UTF8.GetString(outcome.RoutingKey.Span), Key, StringComparison.Ordinal))
                    return new SealedEvidence(stage, bytes.ToArray(), outcome);
            }

            throw new InvalidDataException("The sealed target image is missing the acknowledged write receipt.");
        }

        private static async Task<HandoffLogPosition> ActivateWithoutSourceAsync(
            Authority metadata, Authority target, CatalogTransferClaim claim, SealedEvidence evidence, CancellationToken token)
        {
            await Task.WhenAll(metadata.Committer.ConfirmReadAsync(token), target.Committer.ConfirmReadAsync(token));
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            var route = (target.Committer.GroupId, claim.Epoch, target.Term);
            await DynamicMinorityNativeProbe.VerifyAsync(target.Address, route, "default", [Key], token);
            var batch = claim.Batch!;
            var proof = batch.Decision!;
            var current = catalog.Current!;
            var peers = ConnectParticipants(metadata.App.Services);
            var coordinator = new CatalogHandoffBatch(current.ClusterId, metadata.Committer, current.Groups!, claim, batch, peers);
            _ = await Assert.That(await coordinator.AdvanceAsync(token)).IsFalse();
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var status = await log!.GetStatusAsync(token);
            var stage = await log.ReadTargetStageAsync(claim.Slot, status.CommitIndex, token);
            _ = await Assert.That(stage?.ActivationDecisionIndex).IsEqualTo(batch.DecisionIndex);
            var applied = stage!.LastPosition;
            _ = await Assert.That(status.LastAppliedIndex).IsGreaterThanOrEqualTo(applied.Index);
            _ = await Assert.That(applied.Follows(proof.Ready)).IsTrue();
            _ = await Assert.That(catalog.Current!.Transfers[0]).IsEqualTo(claim);
            await VerifyReceiptAsync(target, evidence, applied, token);
            await DynamicMinorityNativeProbe.VerifyAsync(target.Address, route, "default", [Key], token);
            return applied;
        }

        private static async Task VerifyRecoveryAsync(
            Authority metadata, Authority target, Paused paused, SealedEvidence evidence, HandoffLogPosition applied, CancellationToken token)
        {
            var settled = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            var claim = paused.Claim;
            var current = settled.Slots!.Find(claim.Slot);
            _ = await Assert.That((current.GroupId, current.Epoch)).IsEqualTo((claim.Target, claim.Epoch + 1));
            await WaitForCatalogAsync(target, settled.Revision, token);
            await VerifyValueAsync(target.Address, Key, "catalog-ready", token);
            const string updated = "ack-after-sealing-loss";
            using var channel = CreateBinaryChannel(target.Address);
            var client = new CacheWireClient(channel);
            var write = CreateWrite(Key);
            write.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = updated } };
            _ = await client.SetEntryAsync(write, cancellationToken: token);
            await VerifyValueAsync(target.Address, Key, updated, token);
            _ = await Assert.That(await CompactCommittedPrefixAsync(target, token)).IsGreaterThan(applied.Index);
            await VerifyReceiptAsync(target, evidence, applied, token);
            var retry = CreateWrite(Key);
            retry.OperationId = evidence.Receipt.OperationId;
            _ = await client.SetEntryAsync(retry, cancellationToken: token);
            await VerifyValueAsync(target.Address, Key, updated, token);
        }

        private static async Task VerifyReceiptAsync(Authority target, SealedEvidence evidence, HandoffLogPosition applied, CancellationToken token)
        {
            _ = await Assert.That(target.Committer.Registry.TryGetLog(target.Committer.GroupId, out var log)).IsTrue();
            var expected = evidence.Receipt;
            var lookup = log!.Idempotency.Lookup(expected.OperationScope, expected.OperationId, expected.OperationFingerprint.Span, out var receipt);
            _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That((receipt.LogIndex, receipt.Term)).IsEqualTo((applied.Index, applied.Term));
            _ = await Assert.That(receipt.OutcomePayload.Span.SequenceEqual(expected.OutcomePayload.Span)).IsTrue();
            var status = await log.GetStatusAsync(token);
            var stage = await log.ReadTargetStageAsync(evidence.Stage.Intent.Slot, status.CommitIndex, token);
            _ = await Assert.That(stage?.LastPosition).IsEqualTo(applied);
        }

        private sealed record SealedEvidence(ReplicaTargetStageState Stage, ReadOnlyMemory<byte> Bytes, GroupIdempotencyRecord Receipt);
    }
}
