using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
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
    public Task CompetingDecisionsSurviveElection(bool abortFirst, CancellationToken token) => CompetingDecision.VerifyAsync(abortFirst, DecisionFault.Partition, token);

    private static partial class CompetingDecision
    {
        internal const string Tag = "{catalog-decision-race}";
        private const string Key = "data" + Tag;

        internal static async Task VerifyAsync(bool abortFirst, DecisionFault fault, CancellationToken token)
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
                await using (var a = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), path, diskA, token, network.Bind("n1")))
                await using (var b = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), path, diskB, token, network.Bind("n2")))
                await using (var c = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), path, diskC, token, network.Bind("n3")))
                    expected = await RaceAsync([(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)], network, abortFirst, fault, token);

                network.Heal();
                File.Delete(path);
                await using var first = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), null, diskA, token, network.Bind("n1"));
                await using var second = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), null, diskB, token, network.Bind("n2"));
                await using var third = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), null, diskC, token, network.Bind("n3"));
                await VerifyAfterRestartAsync([(first, nodes[0].Uri), (second, nodes[1].Uri), (third, nodes[2].Uri)], expected, network, token);
            }
            finally
            {
                CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
            }
        }

        private static async Task<DecisionState> RaceAsync(
            (ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, bool abortFirst, DecisionFault fault, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var state = metadata.App.Services.Require<CatalogHostState>();
            try
            {
                await state.WaitUntilAsync(static current => current.Current?.Slots != null, token);
            }
            catch (TimeoutException ex)
            {
                var details = await CatalogElectionDiagnostics.DescribeAsync(hosts, CatalogLogCommand.GroupId, null, token);
                throw new TimeoutException($"Initial slots missing on {state.LocalNodeId} (selected term {metadata.Term}). {details}", ex);
            }

            var starting = state.Current!;
            var slot = RedisHashSlot.GetSlot(Key);
            var owner = starting.Slots!.Find(slot);
            var (leader, rival) = await ClaimOneTargetAsync((metadata, hosts, network), starting, (slot, owner), token);
            metadata = leader;
            var target = metadata.App.Services.Require<CatalogHostState>().Current!.Transfers[0].Target;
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
                var next = fault == DecisionFault.Partition
                    ? await ReplaceMetadataAsync(hosts, network, metadata, pending.Revision, token)
                    : await StoppedLeader.ReplaceAsync(hosts, (metadata, authorities.Source, authorities.Target), fault, (pending, proof), token);
                var challenged = await next.Committer.CommitCatalogAsync(Command(starting.ClusterId, rival), token);
                _ = await Assert.That(challenged.Transfers[0]).IsEqualTo(claim);
                var result = await next.Committer.CommitCatalogAsync(winning, token);
                _ = released.TrySetResult(next.Committer);
                var afterRace = await delayed;
                await StoppedLeader.VerifyDecisionAsync(result, afterRace, proof, abortFirst, token);
                return new DecisionState(owner, afterRace.Transfers[0], afterRace.Revision, next.Term, lost, rival, proof);
            }
            finally
            {
                _ = released.TrySetCanceled(token);
                Task pendingDelivery = delayed;
                await pendingDelivery.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        private static async Task<(Authority Leader, CatalogTransferCommand Rival)> ClaimOneTargetAsync(
            (Authority Metadata, (ServerApplication App, Uri Address)[] Hosts, ReplicaNetworkFaults Network) state,
            CatalogCheckpoint current,
            (int Slot, CatalogSlotRange Owner) placement,
            CancellationToken token)
        {
            var (slot, owner) = placement;
            var targets = new Guid[2];
            var count = 0;
            foreach (var group in current.Groups!.Placements)
            {
                if (group.Plan.GroupId != owner.GroupId && group.Proof != null)
                {
                    targets[count++] = group.Plan.GroupId;
                    if (count == targets.Length)
                        break;
                }
            }

            _ = await Assert.That(count).IsEqualTo(2);
            var first = new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, targets[0], owner.Epoch);
            var second = first with { Target = targets[1] };
            var route = new TaskCompletionSource<ReplicaGroupCommitter>(TaskCreationOptions.RunContinuationsAsynchronously);
            var competing = DeliverAsync(route.Task, Command(current.ClusterId, second), token);
            try
            {
                var accepted = await state.Metadata.Committer.CommitCatalogAsync(Command(current.ClusterId, first), token);
                _ = await Assert.That(accepted.Transfers.Length).IsEqualTo(1);
                var choice = accepted.Transfers[0];
                _ = await Assert.That((choice.Slot, choice.Source, choice.Target, choice.Epoch)).IsEqualTo((slot, owner.GroupId, targets[0], owner.Epoch));
                var successor = await ReplaceMetadataAsync(state.Hosts, state.Network, state.Metadata, accepted.Revision, token);
                route.SetResult(successor.Committer);
                var result = await competing;
                _ = await Assert.That(result.Transfers.Length).IsEqualTo(1);
                _ = await Assert.That(result.Transfers[0]).IsEqualTo(choice);
                _ = await Assert.That(result.Slots!.Find(slot)).IsEqualTo(owner);
                return (successor, second);
            }
            finally
            {
                state.Network.Heal();
                _ = route.TrySetCanceled(token);
                Task pending = competing;
                await pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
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
            (ServerApplication App, Uri Address)[] hosts, DecisionState expected, ReplicaNetworkFaults network, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            _ = await Assert.That(metadata.Term).IsGreaterThan(expected.Term);
            await WaitForCatalogAsync(metadata, expected.Revision, token);
            var repeated = await metadata.Committer.CommitCatalogAsync(expected.Losing, token);
            _ = await Assert.That(repeated.Transfers[0]).IsEqualTo(expected.Claim);
            _ = await Assert.That(repeated.Slots!.Find(expected.Claim.Slot)).IsEqualTo(expected.Owner);
            await RejectRivalAsync(hosts, metadata, expected, repeated, token);
            if (expected.Claim.Batch!.IsAborted)
            {
                await VerifyDelayedInvalidationAsync(metadata, hosts, repeated, token);
                var restored = await FindLeaderAsync(hosts, expected.Claim.Source.ToString("N"), null, token);
                await VerifyValueAsync(restored.Address, "before" + Tag, "source", token);
                _ = await VerifyNewAttemptAsync(metadata, repeated, expected, token);
                var catalog = metadata.App.Services.Require<CatalogHostState>();
                var abandoned = await RejectMismatchedTargetAsync(metadata, catalog.Current!, token);
                var boundary = await VerifyNewAttemptAsync(metadata, catalog.Current!, expected, token);
                var groups = (expected.Claim.Source.ToString("N"), expected.Claim.Target.ToString("N"));
                var pair = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.VerifyAsync(pair, ("resized-attempt", expected.Owner.Epoch, expected.Owner.Epoch), (true, null), Tag, token);
                await VerifyValueAsync(pair.Source.Address, Key, "catalog-ready", token);
                await VerifyResizedProofAsync(metadata, hosts, expected.Proof, boundary, token);
                await VerifyStaleAbortAfterActivationAsync((metadata, hosts, network), abandoned, boundary, token);
                return;
            }

            var result = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            var owner = result.Slots!.Find(expected.Claim.Slot);
            _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((expected.Claim.Target, expected.Owner.Epoch + 1));
            var active = await CreateRace.FindAsync(hosts, (expected.Claim.Source.ToString("N"), owner.GroupId.ToString("N")), null, token);
            await CreateRace.VerifyActivatedAsync(active, (expected.Owner.Epoch, owner.Epoch, result.Revision), (Key, Tag), token);
        }

        private static async Task RejectRivalAsync(
            (ServerApplication App, Uri Address)[] hosts, Authority metadata, DecisionState expected, CatalogCheckpoint repeated, CancellationToken token)
        {
            var rival = expected.Rival;
            var original = expected.Claim;
            var batch = original.Batch!;
            var rejected = await metadata.Committer.CommitCatalogAsync(Command(repeated.ClusterId, rival), token);
            _ = await Assert.That(rejected.Transfers[0]).IsEqualTo(original);
            var groups = (original.Source.ToString("N"), rival.Target.ToString("N"));
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, rejected.Revision, token);
            await Task.WhenAll(pair.Source.Committer.ConfirmReadAsync(token), pair.Target.Committer.ConfirmReadAsync(token));
            var forged = new HandoffInterval(original.Slot, original.Source, rival.Target, original.Epoch, original.ClaimIndex, batch.AttemptIndex, original.Cursor, batch.Upper);
            var peer = metadata.App.Services.Require<CatalogHostState>().LocalNodeId;
            var freeze = new HandoffPeerRequest { Cluster = repeated.ClusterId, Intent = forged, Step = HandoffPeerStep.Freeze };
            var activate = new HandoffPeerRequest
            {
                Cluster = repeated.ClusterId,
                Intent = forged,
                Step = HandoffPeerStep.Activate,
                Freeze = expected.Proof.Freeze,
                Ready = expected.Proof.Ready,
                Digest = expected.Proof.ManifestDigest,
                Sequence = 1,
                Decision = batch.DecisionIndex,
            };
            _ = await Assert.That(await pair.Source.App.Services.Require<IHandoffPeerHandler>().ExecuteAsync(peer, freeze, token)).IsNull();
            _ = await Assert.That(await pair.Target.App.Services.Require<IHandoffPeerHandler>().ExecuteAsync(peer, activate, token)).IsNull();
            await DynamicMinorityNativeProbe.VerifyAsync(pair.Target.Address, (groups.Item2, original.Epoch, pair.Target.Term), "default", [Key], token);
        }

        private static async Task<CatalogTransferClaim> RejectMismatchedTargetAsync(Authority metadata, CatalogCheckpoint pending, CancellationToken token)
        {
            var claim = pending.Transfers[0];
            var batch = claim.Batch!;
            var group = pending.Groups!;
            var peer = ConnectParticipants(metadata.App.Services);
            var interval = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, batch.AttemptIndex, claim.Cursor, batch.Upper);
            var freeze = new HandoffPeerRequest { Cluster = pending.ClusterId, Intent = interval, Step = HandoffPeerStep.Freeze };
            var held = await SendUntilReplyAsync(peer, group, freeze, token);
            var capture = new HandoffPeerRequest { Cluster = pending.ClusterId, Intent = interval, Step = HandoffPeerStep.Capture, Freeze = held.Position };
            var source = await SendUntilReplyAsync(peer, group, capture, token);
            _ = await Assert.That(source.Chunks).IsGreaterThan(0);
            var read = new HandoffPeerRequest { Cluster = pending.ClusterId, Intent = interval, Step = HandoffPeerStep.ReadChunk, Freeze = source.Freeze, Ready = source.Ready };
            var original = await SendUntilReplyAsync(peer, group, read, token);
            var wrong = original.Bytes.ToArray();
            wrong[^1] ^= 1;
            var stage = new HandoffPeerRequest { Cluster = pending.ClusterId, Intent = interval, Step = HandoffPeerStep.StageChunk, Freeze = source.Freeze, Bytes = wrong };
            var stored = await SendUntilReplyAsync(peer, group, stage, token);
            _ = await Assert.That(stored.Chunks).IsEqualTo(1);
            _ = await Assert.That(stored.Ready).IsNull();
            _ = await Assert.That(stored.Digest).IsNotEqualTo(source.Digest);
            var seal = new HandoffPeerRequest
            {
                Cluster = pending.ClusterId,
                Intent = interval,
                Step = HandoffPeerStep.SealTarget,
                Freeze = source.Freeze,
                Sequence = 1,
                Digest = source.Digest,
            };
            _ = await Assert.That(await peer.SendAsync(group, seal, token)).IsNull();
            var inspect = new HandoffPeerRequest { Cluster = pending.ClusterId, Intent = interval, Step = HandoffPeerStep.InspectTarget };
            var rejected = await SendUntilReplyAsync(peer, group, inspect, token);
            _ = await Assert.That(rejected.Ready).IsNull();
            _ = await Assert.That(metadata.App.Services.Require<CatalogHostState>().Current!.Transfers[0].Batch!.DecisionIndex).IsEqualTo(0UL);

            var coordinator = new CatalogHandoffBatch(pending.ClusterId, metadata.Committer, group, claim, batch, peer);
            _ = await Assert.That(await coordinator.AdvanceAsync(token)).IsTrue();
            var catalog = metadata.App.Services.Require<CatalogHostState>().Current!;
            var decided = catalog.Transfers[0].Batch!;
            _ = await Assert.That(decided.IsAborted).IsTrue();
            _ = await Assert.That(decided.Decision).IsNull();
            _ = await Assert.That(catalog.Slots!.Find(claim.Slot)).IsEqualTo(pending.Slots!.Find(claim.Slot));
            return catalog.Transfers[0];
        }

        private static async Task<HandoffBoundary> VerifyNewAttemptAsync(Authority metadata, CatalogCheckpoint repeated, DecisionState expected, CancellationToken token)
        {
            _ = await AdvanceUntilBatchEndsAsync(metadata, token);

            var boundary = HandoffBoundary.FromKey("default", "shorter{catalog-decision-race}"u8);
            var command = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, expected.Claim.Slot, expected.Claim.ClaimIndex, 0, Upper: boundary);
            var next = await metadata.Committer.CommitCatalogAsync(Command(repeated.ClusterId, command), token);
            var attempt = next.Transfers[0].Batch!;
            _ = await Assert.That(attempt.AttemptIndex).IsGreaterThan(expected.Claim.Batch!.AttemptIndex);
            _ = await Assert.That(attempt.Upper).IsEqualTo(boundary);
            var stale = await metadata.Committer.CommitCatalogAsync(expected.Losing, token);
            _ = await Assert.That(stale.Transfers[0].Batch).IsEqualTo(attempt);
            _ = await Assert.That(stale.Transfers[0].Batch!.DecisionIndex).IsEqualTo(0UL);
            return boundary;
        }

        private static async Task VerifyStaleAbortAfterActivationAsync(
            (Authority Metadata, (ServerApplication App, Uri Address)[] Hosts, ReplicaNetworkFaults Network) state,
            CatalogTransferClaim old,
            HandoffBoundary boundary,
            CancellationToken token)
        {
            var approved = await AdvanceUntilBatchEndsAsync(state.Metadata, token);
            var prefix = approved.Transfers[0];
            _ = await Assert.That(prefix.Cursor).IsEqualTo(boundary);
            var batch = old.Batch!;
            _ = await Assert.That(batch.Upper).IsEqualTo(boundary);
            _ = await Assert.That(prefix.CursorIndex).IsGreaterThan(batch.DecisionIndex);
            var pair = await CreateRace.FindAsync(state.Hosts, (prefix.Source.ToString("N"), prefix.Target.ToString("N")), null, token);
            await CreateRace.WaitForViewsAsync(pair, approved.Revision, token);

            var hint = new ClusterDirectHint(pair.Target.Committer.GroupId, prefix.Epoch, pair.Target.Term) with { Asking = true };
            using var channel = CreateBinaryChannel(pair.Target.Address);
            const string value = "acknowledged-after-new-activation";
            var set = new SetEntryAsyncRequest
            {
                CacheName = "default",
                Key = Key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } },
            };
            var directSet = new ClusterDirectCall { Operation = BinaryOperation.SetEntry, Hint = hint, PayloadMessage = set };
            _ = await channel.ExchangeAsync(BinaryOperation.ClusterCall, directSet, SetAsyncResponse.Parser, null, token);

            var stale = new HandoffInterval(old.Slot, old.Source, old.Target, old.Epoch, old.ClaimIndex, batch.AttemptIndex, old.Cursor, batch.Upper);
            var metadataId = state.Metadata.App.Services.Require<CatalogHostState>().LocalNodeId;
            var removal = await RecreateBoundaryAsync(pair.Source, boundary, token);
            var sourceId = pair.Source.App.Services.Require<CatalogHostState>().LocalNodeId;
            using var isolation = state.Network.HoldAppend(sourceId, pair.Source.Committer.GroupId, RpcOperationIdentity.New());
            isolation.Isolate();
            var elected = await FindLeaderAsync(state.Hosts, pair.Source.Committer.GroupId, pair.Source.App, token);
            _ = await Assert.That(elected.Term).IsGreaterThan(pair.Source.Term);
            await WaitForCatalogAsync(elected, approved.Revision, token);
            _ = await CompactCommittedPrefixAsync(elected, token);
            await VerifyRecreationAsync(elected, removal, token);
            await RejectStaleAbortAsync(elected, (metadataId, approved.ClusterId, stale, batch.DecisionIndex, HandoffPeerStep.AbortSource), token);
            await DynamicMinorityNativeProbe.VerifyAsync(elected.Address, (elected.Committer.GroupId, prefix.Epoch, elected.Term), "default", [Key], token);
            await RejectStaleAbortAsync(pair.Target, (metadataId, approved.ClusterId, stale, batch.DecisionIndex, HandoffPeerStep.AbortTarget), token);
            var command = new CatalogTransferCommand(CatalogTransferAction.AbortBatch, old.Slot, old.ClaimIndex, batch.AttemptIndex);
            var unchanged = await state.Metadata.Committer.CommitCatalogAsync(Command(approved.ClusterId, command), token);
            _ = await Assert.That(unchanged.Transfers[0]).IsEqualTo(prefix);

            var get = new GetValueAsyncRequest { CacheName = set.CacheName, Key = Key };
            var directGet = new ClusterDirectCall { Operation = BinaryOperation.GetValue, Hint = hint, PayloadMessage = get };
            var served = await channel.ExchangeAsync(BinaryOperation.ClusterCall, directGet, GetValueAsyncResponse.Parser, null, token);
            _ = await Assert.That((served.Found, served.Value?.StringValue)).IsEqualTo((true, value));
        }

        private static async Task<RemoveAsyncRequest> RecreateBoundaryAsync(Authority leader, HandoffBoundary boundary, CancellationToken token)
        {
            const string key = "shorter" + Tag;
            _ = await Assert.That(HandoffBoundary.FromKey("default", "shorter{catalog-decision-race}"u8)).IsEqualTo(boundary);
            using var channel = CreateBinaryChannel(leader.Address);
            var client = new CacheWireClient(channel);
            var create = new TryAddEntryAsyncRequest
            {
                CacheName = "default",
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "before-delete" } },
            };
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(create, cancellationToken: token)).Added).IsTrue();
            var removal = new RemoveAsyncRequest { CacheName = create.CacheName, Key = key, OperationId = RpcOperationIdentity.New() };
            _ = await Assert.That((await client.RemoveAsync(removal, cancellationToken: token)).Removed).IsTrue();
            create.OperationId = RpcOperationIdentity.New();
            create.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "after-delete" } };
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(create, cancellationToken: token)).Added).IsTrue();
            return removal;
        }

        private static async Task VerifyRecreationAsync(Authority elected, RemoveAsyncRequest removal, CancellationToken token)
        {
            await VerifyValueAsync(elected.Address, removal.Key, "after-delete", token);
            using var channel = CreateBinaryChannel(elected.Address);
            var client = new CacheWireClient(channel);
            _ = await Assert.That((await client.RemoveAsync(removal, cancellationToken: token)).Removed).IsTrue();
            await VerifyValueAsync(elected.Address, removal.Key, "after-delete", token);
        }

        private static async Task RejectStaleAbortAsync(
            Authority recipient, (string Peer, Guid Cluster, HandoffInterval Intent, ulong Decision, HandoffPeerStep Step) stale, CancellationToken token)
        {
            var participant = recipient.App.Services.Require<IHandoffPeerHandler>();
            var request = new HandoffPeerRequest
            {
                Cluster = stale.Cluster,
                Intent = stale.Intent,
                Decision = stale.Decision,
                Step = stale.Step,
            };
            _ = await Assert.That(await participant.ExecuteAsync(stale.Peer, request, token)).IsNull();
        }

        private static async Task<CatalogCheckpoint> AdvanceUntilBatchEndsAsync(Authority metadata, CancellationToken token)
        {
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            var peer = ConnectParticipants(metadata.App.Services);
            await (Catalog: catalog, Metadata: metadata.Committer, Peer: peer).WaitUntilValueAsync(
                static async (state, stopping) =>
                {
                    var current = state.Catalog.Current!;
                    var claim = current.Transfers[0];
                    if (claim.Batch == null)
                        return true;

                    _ = await new CatalogHandoffBatch(current.ClusterId, state.Metadata, current.Groups!, claim, claim.Batch, state.Peer).AdvanceAsync(stopping);
                    return false;
                },
                TimeSpan.FromSeconds(30),
                token);
            return catalog.Current!;
        }

        private sealed record DecisionState(CatalogSlotRange Owner, CatalogTransferClaim Claim, ulong Revision, ulong Term, CatalogLogCommand Losing, CatalogTransferCommand Rival, CatalogTransferDecision Proof);
    }
}
