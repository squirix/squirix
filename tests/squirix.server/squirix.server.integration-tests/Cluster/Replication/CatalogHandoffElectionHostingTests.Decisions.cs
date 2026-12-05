using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Restores one decision after a prepared commit and a competing abort cross a metadata election.</summary>
    /// <param name="abortFirst">Whether the newly elected authority accepts abort before the delayed commit is delivered.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    [Timeout(155_000)]
    public Task CompetingDecisionsSurviveElection(bool abortFirst, CancellationToken token) => CompetingDecision.VerifyAsync(abortFirst, token);

    private static class CompetingDecision
    {
        private const string Tag = "{catalog-decision-race}";
        private const string Key = "data" + Tag;

        internal static async Task VerifyAsync(bool abortFirst, CancellationToken token)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("catalog-competing-decisions");
            var manifest = new GenesisManifest(1, Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
            var path = Path.Join(directory, "genesis.json");
            var (diskA, diskB, diskC) = (Path.Join(directory, "a"), Path.Join(directory, "b"), Path.Join(directory, "c"));
            var network = new ReplicaNetworkFaults();
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                DecisionState expected;
                await using (var a = await StartVoterAsync(owned, (nodes[0], peers), path, diskA, token, configuration: (null, null, null, network.Bind("n1"))))
                await using (var b = await StartVoterAsync(owned, (nodes[1], peers), path, diskB, token, configuration: (null, null, null, network.Bind("n2"))))
                await using (var c = await StartVoterAsync(owned, (nodes[2], peers), path, diskC, token, configuration: (null, null, null, network.Bind("n3"))))
                    expected = await RaceAsync([(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)], network, abortFirst, token);

                File.Delete(path);
                await using var first = await StartVoterAsync(owned, (nodes[0], peers), null, diskA, token);
                await using var second = await StartVoterAsync(owned, (nodes[1], peers), null, diskB, token);
                await using var third = await StartVoterAsync(owned, (nodes[2], peers), null, diskC, token);
                await VerifyAfterRestartAsync([(first, nodes[0].Uri), (second, nodes[1].Uri), (third, nodes[2].Uri)], expected, token);
            }
            finally
            {
                foreach (var node in nodes)
                    ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
                foreach (var voter in manifest.Voters)
                    ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
            }
        }

        private static async Task<DecisionState> RaceAsync(
            (ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, bool abortFirst, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var state = metadata.App.Services.Require<CatalogHostState>();
            await state.WaitUntilAsync(static current => current.Current?.Slots != null, token);
            var starting = state.Current!;
            var slot = RedisHashSlot.GetSlot(Key);
            var owner = starting.Slots!.Find(slot);
            var target = Other(starting.Groups!, owner.GroupId);
            using (var channel = CreateBinaryChannel(metadata.Address))
                await VerifyWriteAsync(new CacheWireClient(channel), Key, token);

            var authorities = await CreateRace.FindAsync(hosts, (owner.GroupId.ToString("N"), target.ToString("N")), null, token);
            await CreateRace.VerifyAsync(authorities, ("before", owner.Epoch, owner.Epoch), (true, null), Tag, token);
            var pending = await StartAsync(metadata, (slot, owner, target), null, token);
            await (Hosts: hosts, pending.Revision).WaitUntilAsync(
                static current => HasAppliedCatalog(current.Hosts, current.Revision),
                token);
            var claim = pending.Transfers[0];
            var attempt = claim.Batch!.AttemptIndex;
            var proof = await StageSingleChunkAsync(metadata, pending, claim, token);
            var decide = Command(starting.ClusterId, new CatalogTransferCommand(CatalogTransferAction.Decide, slot, claim.ClaimIndex, attempt, Decision: proof));
            var abort = Command(starting.ClusterId, new CatalogTransferCommand(CatalogTransferAction.AbortBatch, slot, claim.ClaimIndex, attempt));
            var lost = abortFirst ? decide : abort;
            var winning = abortFirst ? abort : decide;
            var released = new TaskCompletionSource<ReplicaGroupCommitter>(TaskCreationOptions.RunContinuationsAsynchronously);
            var delayed = DeliverAsync(released.Task, lost, token);
            try
            {
                var next = await ReplaceMetadataAsync(hosts, network, metadata, pending.Revision, token);
                var result = await next.Committer.CommitCatalogAsync(winning, token);
                _ = released.TrySetResult(next.Committer);
                var afterRace = await delayed;
                var terminal = result.Transfers[0].Batch!;
                _ = await Assert.That(terminal.DecisionIndex).IsGreaterThan(attempt);
                _ = await Assert.That(terminal.IsAborted).IsEqualTo(abortFirst);
                _ = await Assert.That(afterRace.Transfers[0].Batch).IsEqualTo(terminal);
                return new DecisionState(owner, afterRace.Transfers[0], afterRace.Revision, next.Term, lost);
            }
            finally
            {
                _ = released.TrySetCanceled(token);
                Task pendingDelivery = delayed;
                await pendingDelivery.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        private static async Task<Authority> ReplaceMetadataAsync(
            (ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, Authority former, ulong revision, CancellationToken token)
        {
            var live = Array.FindAll(hosts, host => host.App != former.App);
            var left = live[0].App.Services.Require<CatalogHostState>().LocalNodeId;
            var right = live[1].App.Services.Require<CatalogHostState>().LocalNodeId;
            _ = network.Connect(left, right);
            var next = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, former.App, token);
            _ = await Assert.That(next.Term).IsGreaterThan(former.Term);
            await WaitForCatalogAsync(next, revision, token);
            return next;
        }

        private static async Task<CatalogCheckpoint> DeliverAsync(Task<ReplicaGroupCommitter> route, CatalogLogCommand command, CancellationToken token)
        {
            var next = await route.WaitAsync(token);
            return await next.CommitCatalogAsync(command, token);
        }

        private static async Task<CatalogTransferDecision> StageSingleChunkAsync(
            Authority metadata, CatalogCheckpoint pending, CatalogTransferClaim claim, CancellationToken token)
        {
            var peer = ConnectParticipants(metadata.App.Services);
            var group = pending.Groups!;
            var interval = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, claim.Batch!.AttemptIndex, null, null);
            var lookup = new HandoffPeerRequest { Cluster = pending.ClusterId, Intent = interval, Step = HandoffPeerStep.InspectSource };
            var exported = await SendUntilReplyAsync(peer, group, lookup, token);
            _ = await Assert.That(exported.Chunks).IsEqualTo(1);
            var read = new HandoffPeerRequest { Cluster = pending.ClusterId, Intent = interval, Step = HandoffPeerStep.ReadChunk, Freeze = exported.Freeze, Ready = exported.Ready };
            var bytes = await SendUntilReplyAsync(peer, group, read, token);
            var stage = new HandoffPeerRequest { Cluster = pending.ClusterId, Intent = interval, Step = HandoffPeerStep.StageChunk, Freeze = exported.Freeze, Bytes = bytes.Bytes };
            var staged = await SendUntilReplyAsync(peer, group, stage, token);
            _ = await Assert.That(staged.Chunks).IsEqualTo(1);
            var seal = new HandoffPeerRequest
            {
                Cluster = pending.ClusterId,
                Intent = interval,
                Step = HandoffPeerStep.SealTarget,
                Freeze = exported.Freeze,
                Digest = exported.Digest,
                Sequence = 1,
            };
            var sealedTarget = await SendUntilReplyAsync(peer, group, seal, token);
            _ = await Assert.That(sealedTarget.Digest).IsEqualTo(exported.Digest);
            return new CatalogTransferDecision(exported.Freeze!.Value, sealedTarget.Ready!.Value, sealedTarget.Digest!);
        }

        private static async Task<HandoffPeerReceipt> SendUntilReplyAsync(
            CatalogHandoffPeerClient peer, CatalogGroupDirectory group, HandoffPeerRequest request, CancellationToken token)
        {
            HandoffPeerReceipt? reply = null;
            await (peer, group, request).WaitUntilValueAsync(
                async (state, stopping) =>
                {
                    reply = await state.peer.SendAsync(state.group, state.request, stopping);
                    return reply != null;
                },
                TimeSpan.FromSeconds(20),
                token);
            return reply!;
        }

        private static async Task VerifyAfterRestartAsync(
            (ServerApplication App, Uri Address)[] hosts, DecisionState expected, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            _ = await Assert.That(metadata.Term).IsGreaterThan(expected.Term);
            await WaitForCatalogAsync(metadata, expected.Revision, token);
            var repeated = await metadata.Committer.CommitCatalogAsync(expected.Losing, token);
            _ = await Assert.That(repeated.Transfers[0]).IsEqualTo(expected.Claim);
            _ = await Assert.That(repeated.Slots!.Find(expected.Claim.Slot)).IsEqualTo(expected.Owner);
            if (expected.Claim.Batch!.IsAborted)
            {
                await VerifyNewAttemptAsync(metadata, repeated, expected, token);
                var groups = (expected.Claim.Source.ToString("N"), expected.Claim.Target.ToString("N"));
                var pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.VerifyAsync(pair, ("resized-attempt", expected.Owner.Epoch, expected.Owner.Epoch), (true, null), Tag, token);
                await VerifyValueAsync(pair.Source.Address, Key, "catalog-ready", token);
                return;
            }

            var result = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            var owner = result.Slots!.Find(expected.Claim.Slot);
            _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((expected.Claim.Target, expected.Owner.Epoch + 1));
            var active = await CreateRace.FindAsync(hosts, (expected.Claim.Source.ToString("N"), owner.GroupId.ToString("N")), null, token);
            await CreateRace.VerifyActivatedAsync(active, (expected.Owner.Epoch, owner.Epoch, result.Revision), (Key, Tag), token);
        }

        private static async Task VerifyNewAttemptAsync(Authority metadata, CatalogCheckpoint repeated, DecisionState expected, CancellationToken token)
        {
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            var peer = ConnectParticipants(metadata.App.Services);
            await (Catalog: catalog, Metadata: metadata.Committer, Peer: peer).WaitUntilValueAsync(
                static async (context, stopping) =>
                {
                    var current = context.Catalog.Current!;
                    var claim = current.Transfers[0];
                    if (claim.Batch == null)
                        return true;

                    _ = await new CatalogHandoffBatch(current.ClusterId, context.Metadata, current.Groups!, claim, claim.Batch, context.Peer).AdvanceAsync(stopping);
                    return false;
                },
                token);

            var boundary = HandoffBoundary.FromKey("default", "shorter{catalog-decision-race}"u8);
            var command = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, expected.Claim.Slot, expected.Claim.ClaimIndex, 0, Upper: boundary);
            var next = await metadata.Committer.CommitCatalogAsync(Command(repeated.ClusterId, command), token);
            var attempt = next.Transfers[0].Batch!;
            _ = await Assert.That(attempt.AttemptIndex).IsGreaterThan(expected.Claim.Batch!.AttemptIndex);
            _ = await Assert.That(attempt.Upper).IsEqualTo(boundary);
            var stale = await metadata.Committer.CommitCatalogAsync(expected.Losing, token);
            _ = await Assert.That(stale.Transfers[0].Batch).IsEqualTo(attempt);
            _ = await Assert.That(stale.Transfers[0].Batch!.DecisionIndex).IsEqualTo(0UL);
        }

        private sealed record DecisionState(CatalogSlotRange Owner, CatalogTransferClaim Claim, ulong Revision, ulong Term, CatalogLogCommand Losing);
    }
}
