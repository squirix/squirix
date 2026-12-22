using System;
using System.Diagnostics.Metrics;
using System.Globalization;
using System.IO;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>The source fence uses the same Raft path and native client call paths as a cache mutation.</summary>
public sealed partial class CatalogSourceHandoffHostingTests : NodeIntegrationTestBase
{
    /// <summary>A committed interval fence refuses point reads and writes while another interval in the same slot remains available.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task FrozenIntervalRefusesLiveTraffic(CancellationToken token)
    {
        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var ownedIdentity = identity!;
        var cluster = new Guid(115, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
        var manifest = new GenesisManifest(1, cluster, [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        using var firstDirectory = new TempDirectory("handoff-source-first");
        using var secondDirectory = new TempDirectory("handoff-source-second");
        using var manifestDirectory = new TempDirectory("handoff-source-bootstrap");
        using var redirects = new RespAskingCounters();
        var network = new ReplicaNetworkFaults();
        var path = Path.Join(manifestDirectory, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            ReverseRecovery recovered;
            var native = (nodes[0].Uri, nodes[1].Uri);
            await using (var first = await VoterHost.StartManualHandoffAsync(ownedIdentity, (nodes[0], peers), path, firstDirectory, token, network.Bind(nodes[0].NodeId, redirects.Attach), (manifest.Voters[0].RespAddress, new AdjustableClock())))
            await using (var second = await VoterHost.StartManualHandoffAsync(ownedIdentity, (nodes[1], peers), path, secondDirectory, token, network.Bind(nodes[1].NodeId, redirects.Attach), (manifest.Voters[1].RespAddress, new AdjustableClock())))
            {
                recovered = await VerifyHandoffAsync((first, second), native, cluster, token);
                await RespCutover.VerifyAsync((first, second), native, cluster, network, token);
                _ = await Assert.That(redirects.Read()).IsEqualTo((4L, 12L));
                await Planning.VerifyByteBudgetAsync((first, second), native, token);
                await Reverse.VerifyPrefixCopiesAsync((first, second), recovered.Owner.GroupId, token);
            }

            File.Delete(path);
            await using var restoredFirst = await VoterHost.StartManualHandoffAsync(ownedIdentity, (nodes[0], peers), null, firstDirectory, token);
            await using var restoredSecond = await VoterHost.StartManualHandoffAsync(ownedIdentity, (nodes[1], peers), null, secondDirectory, token);
            await Reverse.VerifyAfterRestartAsync((restoredFirst, restoredSecond), native, recovered, token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
        }
    }

    private static async Task<ReverseRecovery> VerifyHandoffAsync(
        (ServerApplication First, ServerApplication Second) hosts, (Uri First, Uri Second) native, Guid cluster, CancellationToken token)
    {
        const string frozenKey = "a{handoff}";
        const string availableKey = "z{handoff}";
        var slot = RedisHashSlot.GetSlot(frozenKey);
        _ = await Assert.That(RedisHashSlot.GetSlot(availableKey)).IsEqualTo(slot);
        var catalog = hosts.First.Services.Require<CatalogHostState>();
        await catalog.WaitUntilAsync(static view => view.Current?.Slots != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
        var state = catalog.Current!;
        var owner = state.Slots!.Find(slot);
        var target = Planning.OtherGroup(state.Groups!, owner.GroupId);
        var leaders = (hosts.First.Services.Require<ReplicaGroupCommitters>(), hosts.Second.Services.Require<ReplicaGroupCommitters>());
        var (metadata, _) = await AuthorizedAsync(leaders, CatalogLogCommand.GroupId, token);
        var (source, firstIsLeader) = await AuthorizedAsync(leaders, owner.GroupId.ToString("N"), token);
        var intent = await BeginAsync((metadata, source), cluster, slot, owner, target, token);
        var serving = firstIsLeader ? (hosts.First, native.First) : (hosts.Second, native.Second);
        var refused = firstIsLeader ? (hosts.Second, native.Second) : (hosts.First, native.First);
        using var channel = CreateBinaryChannel(serving.Item2);
        var client = new CacheWireClient(channel);
        var compare = await NativeDirect.VerifyAsync((serving, refused), (frozenKey, slot, owner), token);
        var removed = await RetainRemovedKeyAsync(client, source, token);
        var expiry = await HandoffExpiry.SeedAsync(serving.Item1, client, token);
        var freeze = new ReplicaSourceHandoffRecord(1, cluster, default, ReplicaSourceHandoffAction.Freeze, intent);
        await WaitCatalogAsync(source, intent.AttemptIndex, token);
        await RefuseInventedCommandsAsync(source, freeze, token);
        var barrier = await FreezeRemotelyAsync(firstIsLeader ? (hosts.Second, hosts.First) : (hosts.First, hosts.Second), freeze, token);
        _ = await Assert.That(barrier).IsNotNull();
        var (targetLeader, targetIsFirst) = await AuthorizedAsync(leaders, target.ToString("N"), token);
        await WaitCatalogAsync(targetLeader, intent.AttemptIndex, token);
        await SealOnTargetAsync(targetLeader, targetIsFirst ? hosts.Second : hosts.First, intent, barrier!.Value, removed, cluster, token);
        await HandoffExpiry.ProbeFrozenAsync(serving.Item1, client, compare, token);
        await VerifyWriteAsync(client, availableKey, token);

        var aborted = await AbortIntervalAsync(metadata, source, targetLeader, freeze, owner, token);
        using var destination = CreateBinaryChannel(targetIsFirst ? native.First : native.Second);
        var sourceFollower = (firstIsLeader ? hosts.Second : hosts.First).Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(sourceFollower.TryGetLog(source.GroupId, out var exportReplica)).IsTrue();
        var destinationClient = new CacheWireClient(destination);
        _ = await HandoffExpiry.ExposeMissAsync((serving.Item1, refused.Item1), source, client, expiry, token);
        var (activated, proof) = await VerifyActivationAsync(
            metadata,
            (source, targetLeader, exportReplica!),
            freeze,
            removed,
            (client, destinationClient, serving.Item2),
            token);
        var targetFollower = (targetIsFirst ? hosts.Second : hosts.First).Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(targetFollower.TryGetLog(targetLeader.GroupId, out var reverseExport)).IsTrue();
        return new ReverseRecovery(
            await Reverse.VerifyAsync(metadata, (targetLeader, source, reverseExport!), (freeze, proof), activated, (destinationClient, client), token),
            aborted,
            proof);
    }

    private static async Task<HandoffLogPosition?> FreezeRemotelyAsync(
        (ServerApplication Caller, ServerApplication Leader) hosts, ReplicaSourceHandoffRecord freeze, CancellationToken token)
    {
        var pool = hosts.Caller.Services.Require<IServerClientPool>();
        var leader = hosts.Leader.Services.Require<CatalogHostState>().LocalNodeId;
        using var channel = pool.LeaseChannel(leader, token);
        var request = new HandoffPeerRequest { Cluster = freeze.ClusterId, Intent = freeze.Intent, Step = HandoffPeerStep.Freeze };
        var receipt = await channel.Client.SendAsync(PeerOperation.SlotHandoff, request, HandoffPeerReceipt.Parser, channel.Token);
        return receipt.Position;
    }

    private static async Task RefuseInventedCommandsAsync(ReplicaGroupCommitter source, ReplicaSourceHandoffRecord freeze, CancellationToken token)
    {
        var wider = freeze with { Intent = freeze.Intent with { Upper = null } };
        _ = await Assert.That(await source.CommitSourceHandoffAsync(wider, token)).IsNull();
        var prematureAbort = freeze with { Action = ReplicaSourceHandoffAction.Abort, DecisionIndex = freeze.Intent.AttemptIndex + 1 };
        _ = await Assert.That(await source.CommitSourceHandoffAsync(prematureAbort, token)).IsNull();
    }

    private static async Task<ReplicaSourceHandoffRecord> AbortIntervalAsync(
        ReplicaGroupCommitter metadata,
        ReplicaGroupCommitter source,
        ReplicaGroupCommitter target,
        ReplicaSourceHandoffRecord freeze,
        CatalogSlotRange owner,
        CancellationToken token)
    {
        var intent = freeze.Intent;
        var cluster = freeze.ClusterId;
        var abort = new CatalogTransferCommand(CatalogTransferAction.AbortBatch, intent.Slot, intent.ClaimIndex, intent.AttemptIndex);
        var decision = await metadata.CommitCatalogAsync(Command(cluster, abort), token);
        var decisionIndex = decision.Transfers[0].Batch!.DecisionIndex;
        await WaitCatalogAsync(source, decisionIndex, token);
        await WaitCatalogAsync(target, decisionIndex, token);
        var clearStage = new ReplicaTargetStageRecord(1, cluster, default, ReplicaTargetStageAction.Abort, intent, AbortIndex: decisionIndex);
        _ = await Assert.That((await target.CommitTargetStageAsync(clearStage, token))!.IsAborted).IsTrue();
        var release = freeze with { Action = ReplicaSourceHandoffAction.Abort, DecisionIndex = decisionIndex };
        _ = await Assert.That(await source.CommitSourceHandoffAsync(release, token)).IsNotNull();
        var observation = abort with { Action = CatalogTransferAction.ObserveAbort, Observation = source.Applier.SourceAuthority!.Read(intent.Slot)!.LastPosition };
        var reopened = await metadata.CommitCatalogAsync(Command(cluster, observation), token);
        _ = await Assert.That(reopened.Transfers[0].Batch).IsNull();
        _ = await Assert.That(reopened.Slots!.Find(intent.Slot)).IsEqualTo(owner);
        return release;
    }

    private static async Task<(CatalogSlotRange Owner, ActivatedPrefix Prefix)> VerifyActivationAsync(
        ReplicaGroupCommitter metadata,
        (ReplicaGroupCommitter Source, ReplicaGroupCommitter Target, IFollowerLog ExportReplica) groups,
        ReplicaSourceHandoffRecord prior,
        GroupIdempotencyRecord removed,
        (CacheWireClient Source, CacheWireClient Target, Uri SourceAddress) clients,
        CancellationToken token)
    {
        const string delayedKey = "a{handoff}";
        var upstream = new IPEndPoint(IPAddress.Loopback, clients.SourceAddress.Port);
        await using var proxy = TcpPartitionProxy.StartListening(upstream, token);
        using var delayedChannel = CreateBinaryChannel(new UriBuilder(clients.SourceAddress) { Port = proxy.ListenEndPoint.Port }.Uri);
        var delayedClient = new CacheWireClient(delayedChannel);
        var read = new GetValueAsyncRequest { CacheName = "default", Key = delayedKey };
        _ = await Assert.That((await delayedClient.GetValueAsync(read, cancellationToken: token)).Value!.StringValue).IsEqualTo("catalog-ready");

        proxy.Hold(ProxyDirection.UpstreamToClient);
        var delayedWrite = SourceReplies.WriteAsync(delayedClient, delayedKey, token);
        await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
        _ = await Assert.That(delayedWrite.IsCompleted).IsFalse();
        _ = await Assert.That((await clients.Source.GetValueAsync(read, cancellationToken: token)).Value!.StringValue).IsEqualTo("delayed-source");

        var uncertain = await SourceReplies.DropCreateReplyAsync(clients.Source, clients.SourceAddress, token);
        var move = new CatalogTransferClaim(prior.Intent.Slot, prior.Intent.Source, prior.Intent.Target, prior.Intent.Epoch, prior.Intent.ClaimIndex);
        var leaders = (groups.Source, groups.Target);
        var first = await StartIntervalAsync(metadata, leaders, move, prior.Intent.Upper, prior.ClusterId, token);
        var initial = await CopyFrozenImageAsync(groups, first, token);
        var (prefix, proof) = await ActivatePrefixAsync(metadata, leaders, first, initial, token);
        _ = await Assert.That(prefix.Slots!.Find(first.Intent.Slot).GroupId).IsEqualTo(first.Intent.Source);
        await WaitCatalogAsync(groups.Target, prefix.Revision, token);
        await Reverse.VerifyActivationGenerationAsync(groups.Target, proof, true);
        _ = await Assert.That((await clients.Target.GetValueAsync(read, cancellationToken: token)).Value!.StringValue).IsEqualTo("delayed-source");

        var boundary = HandoffBoundary.FromKey("default", "t{handoff}"u8);
        var middle = await StartIntervalAsync(metadata, leaders, prefix.Transfers[0], boundary, prior.ClusterId, token);
        _ = await Assert.That(groups.Target.Applier.Owners!.GetOwner("default", "a{handoff}")).IsEqualTo(groups.Target.GroupId);
        await Task.WhenAll(
            VerifyRefusedAsync(clients.Source, "n{handoff}", token),
            VerifyWriteAsync(clients.Target, "a{handoff}", token),
            VerifyWriteAsync(clients.Source, "z{handoff}", token),
            GapWrites.CreateAndUpdateAsync(clients.Target, "e{handoff}", token),
            GapWrites.CreateAndUpdateAsync(clients.Source, "t{handoff}", token),
            GapWrites.CreateAndUpdateAsync(clients.Source, "v{handoff}", token));
        var empty = await CopyFrozenImageAsync(groups, middle, token);
        var advanced = await ActivateAsync(metadata, leaders, middle, empty, token);

        var last = await StartIntervalAsync(metadata, leaders, advanced.Transfers[0], null, prior.ClusterId, token);
        var tail = await CopyFrozenImageAsync(groups, last, token);
        var activated = await ActivateAsync(metadata, leaders, last, tail, token);
        await WaitCatalogAsync(groups.Target, activated.Revision, token);
        var active = activated.Slots!.Find(last.Intent.Slot);
        _ = await Assert.That(active.GroupId).IsEqualTo(last.Intent.Target);
        await VerifyMovedValuesAsync(clients.Target, removed.OperationId, token);
        await GapWrites.VerifyAsync(clients.Target, token);
        await SourceReplies.DeliverAsync(proxy, delayedWrite);
        _ = await Assert.That((await clients.Target.GetValueAsync(read, cancellationToken: token)).Value!.StringValue).IsEqualTo("catalog-ready");
        await SourceReplies.VerifyCreateReplayAsync(clients.Target, uncertain, token);
        return (active, proof);
    }

    private static async Task<ReplicaSourceHandoffRecord> StartIntervalAsync(
        ReplicaGroupCommitter metadata,
        (ReplicaGroupCommitter Source, ReplicaGroupCommitter Target) groups,
        CatalogTransferClaim transfer,
        HandoffBoundary? upper,
        Guid cluster,
        CancellationToken token)
    {
        var begin = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, transfer.Slot, transfer.ClaimIndex, 0, Upper: upper, CursorIndex: transfer.CursorIndex);
        var claim = (await metadata.CommitCatalogAsync(Command(cluster, begin), token)).Transfers[0];
        var intent = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, claim.Batch!.AttemptIndex, claim.Cursor, claim.Batch.Upper);
        await WaitCatalogAsync(groups.Source, intent.AttemptIndex, token);
        await WaitCatalogAsync(groups.Target, intent.AttemptIndex, token);
        var freeze = new ReplicaSourceHandoffRecord(1, cluster, default, ReplicaSourceHandoffAction.Freeze, intent);
        var applied = (await groups.Source.CommitSourceHandoffAsync(freeze, token))!.Value;
        return freeze with { Position = applied };
    }

    private static async Task VerifyMovedValuesAsync(CacheWireClient destination, string removeId, CancellationToken token)
    {
        foreach (var key in new[] { "a{handoff}", "z{handoff}" })
        {
            var read = await destination.GetValueAsync(new GetValueAsyncRequest { CacheName = "default", Key = key }, cancellationToken: token);
            _ = await Assert.That(read.Value!.StringValue).IsEqualTo("catalog-ready");
        }

        var retry = new RemoveAsyncRequest { CacheName = "default", Key = "b{handoff}", OperationId = removeId };
        _ = await Assert.That((await destination.RemoveAsync(retry, cancellationToken: token)).Removed).IsTrue();
        await HandoffExpiry.VerifyMissingAsync(destination, token);
    }

    private static async Task<(ReplicaTargetStageState Source, ReplicaTargetStageState Target)> CopyFrozenImageAsync(
        (ReplicaGroupCommitter Source, ReplicaGroupCommitter Target, IFollowerLog ExportReplica) groups, ReplicaSourceHandoffRecord freeze, CancellationToken token)
    {
        var exporter = groups.Source.SourceImageCopy!;
        var image = (await exporter.CaptureAsync(groups.Source, freeze, token))!;
        _ = await Assert.That((await exporter.CaptureAsync(groups.Source, freeze, token))!.Ready).IsEqualTo(image.Ready);
        await (Log: groups.ExportReplica, Index: image.Ready!.Value.Index).WaitUntilValueAsync(
            static async (state, cancellationToken) => (await state.Log.GetStatusAsync(cancellationToken)).CommitIndex >= state.Index,
            token);
        var exported = (await groups.ExportReplica.ReadTargetStageAsync(freeze.Intent.Slot, image.Ready.Value.Index, token))!;
        _ = await Assert.That((exported.Ready, exported.ChunkCount, exported.Digest)).IsEqualTo((image.Ready, image.ChunkCount, image.Digest));
        if (exported.ChunkCount != 0)
        {
            var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(groups.ExportReplica, exported, 0, token);
            var first = new ReplicaTargetStageRecord(1, freeze.ClusterId, default, ReplicaTargetStageAction.Chunk, freeze.Intent, freeze.Position, Payload: bytes);
            _ = await Assert.That((await groups.Target.CommitTargetStageAsync(first, token))!.ChunkCount).IsEqualTo(1);
        }

        var target = (await ReplicaSourceImageCopy.CopyAsync(groups.ExportReplica, exported, groups.Target, freeze.ClusterId, token))!;
        _ = await Assert.That((target.Digest, target.ChunkCount)).IsEqualTo((image.Digest, image.ChunkCount));
        return (image, target);
    }

    private static async Task<CatalogCheckpoint> ActivateAsync(
        ReplicaGroupCommitter metadata,
        (ReplicaGroupCommitter Source, ReplicaGroupCommitter Target) groups,
        ReplicaSourceHandoffRecord freeze,
        (ReplicaTargetStageState Source, ReplicaTargetStageState Target) staged,
        CancellationToken token,
        Func<CancellationToken, Task>? beforeApply = null)
    {
        var ready = staged.Target;
        var intent = freeze.Intent;
        var cluster = freeze.ClusterId;
        var proof = new CatalogTransferDecision(ready.SourceFreeze!.Value, ready.Ready!.Value, ready.Digest);
        var decide = new CatalogTransferCommand(CatalogTransferAction.Decide, intent.Slot, intent.ClaimIndex, intent.AttemptIndex, Decision: proof);
        var uncommitted = new ReplicaTargetStageRecord(
            1,
            cluster,
            default,
            ReplicaTargetStageAction.Activate,
            intent,
            proof.Freeze,
            ready.ChunkCount,
            Digest: proof.ManifestDigest,
            ActivationDecisionIndex: intent.AttemptIndex + 1,
            SealedAt: proof.Ready);
        _ = await Assert.That(await groups.Target.CommitTargetStageAsync(uncommitted, token)).IsNull();
        var decided = await metadata.CommitCatalogAsync(Command(cluster, decide), token);
        var decisionIndex = decided.Transfers[0].Batch!.DecisionIndex;
        await WaitCatalogAsync(groups.Target, decisionIndex, token);
        if (beforeApply != null)
        {
            await WaitCatalogAsync(groups.Source, decisionIndex, token);
            await beforeApply(token);
        }

        var command = uncommitted with { ActivationDecisionIndex = decisionIndex };
        var applied = (await groups.Target.CommitTargetStageAsync(command, token))!;
        _ = await Assert.That(applied.ActivationDecisionIndex).IsEqualTo(decisionIndex);
        _ = await Assert.That((await groups.Target.CommitTargetStageAsync(command, token))!.LastPosition).IsEqualTo(applied.LastPosition);
        await WaitCatalogAsync(groups.Source, decisionIndex, token);
        var retire = freeze with { Action = ReplicaSourceHandoffAction.Retire, DecisionIndex = decisionIndex, Freeze = proof.Freeze, Ready = proof.Ready, Activation = applied.LastPosition };
        _ = await Assert.That(await ReplicaSourceImageCopy.ReleaseAsync(groups.Source, staged.Source, cluster, decisionIndex, token)).IsNull();
        _ = await Assert.That(await groups.Source.CommitSourceHandoffAsync(retire, token)).IsNotNull();
        var released = (await ReplicaSourceImageCopy.ReleaseAsync(groups.Source, staged.Source, cluster, decisionIndex, token))!;
        _ = await Assert.That(released.ActivationDecisionIndex).IsEqualTo(decisionIndex);
        var observation = decide with { Action = CatalogTransferAction.ObserveActivation, Observation = applied.LastPosition, Decision = null };
        return await metadata.CommitCatalogAsync(Command(cluster, observation), token);
    }

    private static async Task<GroupIdempotencyRecord> RetainRemovedKeyAsync(CacheWireClient client, ReplicaGroupCommitter source, CancellationToken token)
    {
        const string key = "b{handoff}";
        await VerifyWriteAsync(client, key, token);
        var id = RpcOperationIdentity.New();
        var request = new RemoveAsyncRequest { CacheName = "default", Key = key, OperationId = id };
        _ = await Assert.That((await client.RemoveAsync(request, cancellationToken: token)).Removed).IsTrue();
        _ = await Assert.That(source.Registry.TryGetLog(source.GroupId, out var log)).IsTrue();
        var fingerprint = ReplicaOperationFingerprints.Remove(id, request.CacheName, key);
        var lookup = log!.Idempotency.Lookup(request.CacheName, id, fingerprint, out var outcome);
        _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(Encoding.UTF8.GetString(outcome.RoutingKey.Span)).IsEqualTo(key);
        return outcome;
    }

    private static async Task SealOnTargetAsync(
        ReplicaGroupCommitter leader,
        ServerApplication follower,
        HandoffInterval intent,
        HandoffLogPosition sourceFreeze,
        GroupIdempotencyRecord removed,
        Guid cluster,
        CancellationToken token)
    {
        var item = new ReplicaHandoffImageItem(Outcome: removed);
        var bytes = ReplicaHandoffImageCodec.Encode(in item);
        var first = bytes.AsMemory(0, 3);
        var second = bytes.AsMemory(3);
        var chunk = new ReplicaTargetStageRecord(1, cluster, default, ReplicaTargetStageAction.Chunk, intent, sourceFreeze, Payload: first);
        var firstStage = await leader.CommitTargetStageAsync(chunk, token);
        var staged = await leader.CommitTargetStageAsync(chunk with { Sequence = 1, Payload = second }, token);
        _ = await Assert.That(staged!.ChunkCount).IsEqualTo(2);
        var digest = ReplicaTargetStageDigest.Extend(firstStage!.Digest, ReplicaTargetStageDigest.Hash(second.Span));
        var seal = new ReplicaTargetStageRecord(1, cluster, default, ReplicaTargetStageAction.Seal, intent, sourceFreeze, 2, Digest: digest);
        var ready = await leader.CommitTargetStageAsync(seal, token);
        _ = await Assert.That(ready!.Ready).IsEqualTo(ready.LastPosition);
        var registry = follower.Services.Require<ReplicaGroupRegistry>();
        _ = await Assert.That(registry.TryGetLog(leader.GroupId, out var log)).IsTrue();
        await (Log: log!, Index: ready.LastPosition.Index).WaitUntilValueAsync(
            static async (state, cancellationToken) => (await state.Log.GetStatusAsync(cancellationToken)).CommitIndex >= state.Index,
            token);
        var replicated = (await log!.ReadTargetStageAsync(intent.Slot, ready.LastPosition.Index, token))!;
        _ = await Assert.That((replicated.Intent, replicated.SourceFreeze, replicated.FirstIndex, replicated.LastPosition))
            .IsEqualTo((ready.Intent, ready.SourceFreeze, ready.FirstIndex, ready.LastPosition));
        _ = await Assert.That((replicated.ChunkCount, replicated.Digest, replicated.Ready))
            .IsEqualTo((ready.ChunkCount, ready.Digest, ready.Ready));
        _ = await Assert.That(replicated.ChunkIndexes.Count).IsEqualTo(ready.ChunkIndexes.Count);
        for (var i = 0; i < ready.ChunkIndexes.Count; i++)
            _ = await Assert.That(replicated.ChunkIndexes[i]).IsEqualTo(ready.ChunkIndexes[i]);
        var image = new ReplicaHandoffImageReader(log, replicated);
        var replayed = (await image.ReadAsync(token))!.Value.Outcome!.Value;
        _ = await Assert.That((replayed.OperationId, replayed.LogIndex, replayed.Term)).IsEqualTo((removed.OperationId, removed.LogIndex, removed.Term));
        _ = await Assert.That(replayed.RoutingKey.Span.SequenceEqual(removed.RoutingKey.Span)).IsTrue();
        _ = await Assert.That(await image.ReadAsync(token)).IsNull();
    }

    private static async Task VerifyRefusedAsync(CacheWireClient client, string key, CancellationToken token, UpdateAsyncRequest? compare = null)
    {
        var read = client.GetValueAsync(new GetValueAsyncRequest { CacheName = "default", Key = key }, cancellationToken: token);
        var readError = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(read, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        if (compare != null)
        {
            var conditional = client.UpdateAsync(compare, cancellationToken: token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(conditional, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(error.StatusCode).IsEqualTo(readError.StatusCode);
        }

        var write = client.SetEntryAsync(CreateWrite(key), cancellationToken: token);
        var writeError = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(write, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That((readError.StatusCode, readError.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
        _ = await Assert.That((writeError.StatusCode, writeError.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
    }

    private static async Task<HandoffInterval> BeginAsync(
        (ReplicaGroupCommitter Metadata, ReplicaGroupCommitter Source) leaders, Guid cluster, int slot, CatalogSlotRange owner, Guid target, CancellationToken token)
    {
        var metadata = leaders.Metadata;
        var request = new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, target, owner.Epoch);
        var claimed = (await metadata.CommitCatalogAsync(Command(cluster, request), token)).Transfers[0];
        var upper = await Planning.PlanAsync(leaders.Source, claimed, token);
        _ = await Assert.That(upper).IsNotNull();
        var begin = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, slot, claimed.ClaimIndex, 0, Upper: upper);
        var pending = (await metadata.CommitCatalogAsync(Command(cluster, begin), token)).Transfers[0];
        return new HandoffInterval(slot, owner.GroupId, target, owner.Epoch, pending.ClaimIndex, pending.Batch!.AttemptIndex, pending.Cursor, pending.Batch.Upper);
    }

    private static async Task<(ReplicaGroupCommitter Owner, bool First)> AuthorizedAsync(
        (ReplicaGroupCommitters First, ReplicaGroupCommitters Second) nodes, string group, CancellationToken token)
    {
        await (nodes, group).WaitUntilAsync(
            static state => state.nodes.First.FindAuthorized(state.group) != null || state.nodes.Second.FindAuthorized(state.group) != null,
            token);
        return nodes.First.FindAuthorized(group) is { } found ? (found, true) : (nodes.Second.FindAuthorized(group)!, false);
    }

    private static Task WaitCatalogAsync(ReplicaGroupCommitter committer, ulong revision, CancellationToken token) =>
        (Committer: committer, Revision: revision).WaitUntilAsync(static state => state.Committer.ReadCatalog?.Invoke()?.Revision >= state.Revision, token);

    private static CatalogLogCommand Command(Guid cluster, CatalogTransferCommand transfer) =>
        new(1, cluster, 0, 0, CatalogOperation.Transfer, null, null, null, Transfer: transfer);

    private static async Task<(CatalogCheckpoint Checkpoint, ActivatedPrefix Evidence)> ActivatePrefixAsync(
        ReplicaGroupCommitter metadata,
        (ReplicaGroupCommitter Source, ReplicaGroupCommitter Target) leaders,
        ReplicaSourceHandoffRecord freeze,
        (ReplicaTargetStageState Source, ReplicaTargetStageState Target) staged,
        CancellationToken token)
    {
        var checkpoint = await ActivateAsync(metadata, leaders, freeze, staged, token);
        var applied = await ReadActivatedPrefixAsync(leaders.Target, freeze.Intent, token);
        return (checkpoint, new ActivatedPrefix(freeze, staged.Source, applied));
    }

    private static async Task<ReplicaTargetStageState> ReadActivatedPrefixAsync(ReplicaGroupCommitter target, HandoffInterval intent, CancellationToken token)
    {
        _ = await Assert.That(target.Registry.TryGetLog(target.GroupId, out var found)).IsTrue();
        var log = found!;
        var through = (await log.GetStatusAsync(token)).CommitIndex;
        var activated = (await log.ReadTargetStageAsync(intent.Slot, through, token))!;
        _ = await Assert.That(activated.Intent).IsEqualTo(intent);
        _ = await Assert.That(activated.ActivationDecisionIndex).IsGreaterThan(intent.AttemptIndex);
        return activated;
    }

    private static class GapWrites
    {
        internal static async Task CreateAndUpdateAsync(CacheWireClient client, string key, CancellationToken token)
        {
            var create = new TryAddEntryAsyncRequest
            {
                CacheName = "default",
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "created-" + key } },
            };
            _ = await Assert.That((await client.AddEntryIfAbsentAsync(create, cancellationToken: token)).Added).IsTrue();
            var read = await client.GetEntryAsync(new GetEntryAsyncRequest { CacheName = create.CacheName, Key = key }, cancellationToken: token);
            _ = await Assert.That(read.EntryVersion).IsNotNull();
            var compare = new UpdateAsyncRequest
            {
                CacheName = create.CacheName,
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                ExpectedVersion = read.EntryVersion,
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "updated-" + key } },
            };
            _ = await Assert.That((await client.UpdateAsync(compare, cancellationToken: token)).Updated).IsTrue();
            compare.OperationId = RpcOperationIdentity.New();
            compare.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "stale-" + key } };
            _ = await Assert.That((await client.UpdateAsync(compare, cancellationToken: token)).Updated).IsFalse();
        }

        internal static async Task VerifyAsync(CacheWireClient client, CancellationToken token)
        {
            foreach (var key in new[] { "e{handoff}", "t{handoff}", "v{handoff}" })
            {
                var read = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = "default", Key = key }, cancellationToken: token);
                _ = await Assert.That((read.Found, read.Value?.StringValue)).IsEqualTo((true, "updated-" + key));
            }
        }
    }

    private static class HandoffExpiry
    {
        internal const string Key = "d{handoff}";
        private const string Cache = "default";

        internal static async Task<DateTime> SeedAsync(ServerApplication node, CacheWireClient client, CancellationToken token)
        {
            var clock = node.Services.Require<TimeProvider>();
            var expiry = DateTimeOffset.FromUnixTimeMilliseconds(clock.GetUtcNow().AddMinutes(3).ToUnixTimeMilliseconds()).UtcDateTime;
            var write = CreateWrite(Key);
            write.Entry = write.Entry.GetValueOrDefault() with { ExpiresUtc = expiry };
            _ = await client.SetEntryAsync(write, cancellationToken: token);
            return expiry;
        }

        internal static async Task ProbeFrozenAsync(ServerApplication node, CacheWireClient client, UpdateAsyncRequest compare, CancellationToken token)
        {
            var clock = ThrowHelper.Required(node.Services.Require<TimeProvider>() as AdjustableClock, "The source clock is not adjustable.");
            clock.SetOffset(TimeSpan.FromMinutes(6));
            try
            {
                var remove = new RemoveAsyncRequest { CacheName = Cache, Key = Key, OperationId = RpcOperationIdentity.New() };
                var pending = client.RemoveAsync(remove, cancellationToken: token);
                await Task.WhenAll(VerifyRefusedAsync(client, compare.Key, token, compare), VerifyRefusedAsync(client, Key, token));
                var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(10), TimeProvider.System, token);
                _ = await Assert.That((failure.StatusCode, failure.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
            }
            finally
            {
                clock.SetOffset(TimeSpan.Zero);
            }
        }

        internal static async Task<ulong> ExposeMissAsync(
            (ServerApplication Leader, ServerApplication Peer) hosts, ReplicaGroupCommitter source, CacheWireClient client, DateTime expiry, CancellationToken token)
        {
            var clock = ThrowHelper.Required(hosts.Leader.Services.Require<TimeProvider>() as AdjustableClock, "Expected an adjustable clock.");
            var peer = ThrowHelper.Required(hosts.Peer.Services.Require<TimeProvider>() as AdjustableClock, "Expected an adjustable clock.");
            var local = hosts.Leader.Services.Require<OwnerCache>().Value;
            var stored = await local.GetEntryAsync(new CacheKey(Cache, Key), token);
            _ = await Assert.That(stored?.ExpiresUtc).IsEqualTo(expiry);
            var tombstone = ReplicaExpirationOperationId.Create(source.GroupId, Cache, Key, ThrowHelper.Required(stored, "Missing stored entry.").Version, expiry);
            _ = await Assert.That(source.Registry.TryGetLog(source.GroupId, out var log)).IsTrue();
            var prior = (await log!.GetStatusAsync(token)).CommitIndex;

            clock.SetOffset(TimeSpan.FromMinutes(6));
            try
            {
                await VerifyUncertainAsync(client, source, token);
                _ = await Assert.That((await log.GetStatusAsync(token)).CommitIndex).IsEqualTo(prior);
                _ = await Assert.That((await local.GetEntryAsync(new CacheKey(Cache, Key), token))?.Version).IsEqualTo(ThrowHelper.Required(stored, "Missing stored entry.").Version);
                peer.SetOffset(TimeSpan.FromMinutes(6));
                await source.ConfirmReadAsync(token);
                await VerifyMissingAsync(client, token);
                var read = await log.ReadEntriesAsync(prior + 1, 1, token);
                _ = await Assert.That(read.CommitIndex).IsGreaterThan(prior);
                _ = await Assert.That(read.Entries.Count).IsEqualTo(1);
                var frame = read.Entries[0];
                var record = source.Applier.RangeCluster.HasValue
                    ? RangeMutationCodec.Read(frame.Payload, new(frame.LogIndex, frame.Term), out _)
                    : ReplicaLogCodec.DecodeBorrowed(frame.Payload);
                _ = await Assert.That((record?.OperationId, record?.OperationScope, record?.CacheName))
                    .IsEqualTo((tombstone, ReplicaExpirationOperationId.OperationScope, Cache));
                _ = await Assert.That(record?.MutationKind).IsEqualTo(ReplicaMutationKinds.Expire);
            }
            finally
            {
                clock.SetOffset(TimeSpan.Zero);
                peer.SetOffset(TimeSpan.Zero);
            }

            _ = await Assert.That(clock.GetUtcNow().UtcDateTime).IsLessThan(expiry);
            await VerifyMissingAsync(client, token);
            return prior + 1;
        }

        internal static async Task VerifyUncertainAsync(CacheWireClient client, ReplicaGroupCommitter source, CancellationToken token)
        {
            var request = new GetValueAsyncRequest { CacheName = Cache, Key = Key };
            var pending = client.GetValueAsync(request, cancellationToken: token);
            var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That((refusal.StatusCode, refusal.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ExpirationPendingDetail));
            var expiry = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(source.ExpireAsync(Cache, Key, token), TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That((expiry.StatusCode, expiry.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ExpirationPendingDetail));
        }

        internal static async Task VerifyMissingAsync(CacheWireClient client, CancellationToken token)
        {
            var read = new GetValueAsyncRequest { CacheName = Cache, Key = Key };
            _ = await Assert.That((await client.GetValueAsync(read, cancellationToken: token)).Found).IsFalse();
        }
    }

    private static class SourceReplies
    {
        internal static async Task DeliverAsync(TcpPartitionProxy proxy, Task delayedWrite)
        {
            _ = await Assert.That(delayedWrite.IsCompleted).IsFalse();
            proxy.Release(ProxyDirection.UpstreamToClient);
            await delayedWrite;
        }

        internal static async Task<TryAddEntryAsyncRequest> DropCreateReplyAsync(CacheWireClient source, Uri address, CancellationToken token)
        {
            var request = new TryAddEntryAsyncRequest
            {
                CacheName = "default",
                Key = "c{handoff}",
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "created-on-source" } },
            };
            var read = new GetValueAsyncRequest { CacheName = request.CacheName, Key = request.Key };
            var upstream = new IPEndPoint(IPAddress.Loopback, address.Port);
            await using var proxy = TcpPartitionProxy.StartListening(upstream, token);
            using var caller = CreateBinaryChannel(new UriBuilder(address) { Port = proxy.ListenEndPoint.Port }.Uri);
            var transported = new CacheWireClient(caller);
            _ = await Assert.That((await transported.GetValueAsync(read, cancellationToken: token)).Found).IsFalse();
            proxy.Hold(ProxyDirection.UpstreamToClient);
            var ambiguous = transported.AddEntryIfAbsentAsync(request, cancellationToken: token);
            await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
            _ = await Assert.That(ambiguous.IsCompleted).IsFalse();
            _ = await Assert.That((await source.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo("created-on-source");
            await proxy.PartitionAsync();
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(ambiguous, TimeSpan.FromSeconds(8), TimeProvider.System, token);
            _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.Unavailable);
            return request;
        }

        internal static async Task VerifyCreateReplayAsync(CacheWireClient target, TryAddEntryAsyncRequest request, CancellationToken token)
        {
            var read = new GetValueAsyncRequest { CacheName = request.CacheName, Key = request.Key };
            _ = await Assert.That((await target.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo("created-on-source");
            var remove = new RemoveAsyncRequest { CacheName = request.CacheName, Key = request.Key, OperationId = RpcOperationIdentity.New() };
            _ = await Assert.That((await target.RemoveAsync(remove, cancellationToken: token)).Removed).IsTrue();
            _ = await Assert.That((await target.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
            _ = await Assert.That((await target.GetValueAsync(read, cancellationToken: token)).Found).IsFalse().Because("replaying the retained operation must not resurrect the deleted key");
            request.OperationId = RpcOperationIdentity.New();
            _ = await Assert.That((await target.AddEntryIfAbsentAsync(request, cancellationToken: token)).Added).IsTrue();
            _ = await Assert.That((await target.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo("created-on-source");
        }

        internal static async Task WriteAsync(CacheWireClient client, string key, CancellationToken token)
        {
            var request = CreateWrite(key);
            request.Entry = request.Entry.GetValueOrDefault() with { Value = new CacheValue { StringValue = "delayed-source" } };
            _ = await client.SetEntryAsync(request, cancellationToken: token);
        }
    }

    private sealed record ActivatedPrefix(ReplicaSourceHandoffRecord Freeze, ReplicaTargetStageState SourceImage, ReplicaTargetStageState Activated);

    private sealed record ReverseRecovery(CatalogSlotRange Owner, ReplicaSourceHandoffRecord Aborted, ActivatedPrefix Prefix);

    private static class Reverse
    {
        private const string AfterReverse = "after-reverse-activation";

        internal static async Task<CatalogSlotRange> VerifyAsync(
            ReplicaGroupCommitter metadata,
            (ReplicaGroupCommitter Source, ReplicaGroupCommitter Target, IFollowerLog ExportReplica) groups,
            (ReplicaSourceHandoffRecord Aborted, ActivatedPrefix Forward) earlier,
            CatalogSlotRange from,
            (CacheWireClient Source, CacheWireClient Target) clients,
            CancellationToken token)
        {
            const string key = "a{handoff}";
            const string value = "after-first-activation";
            var old = earlier.Aborted;
            var replacement = CreateWrite(key);
            replacement.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } };
            _ = await clients.Source.SetEntryAsync(replacement, cancellationToken: token);
            _ = await Assert.That(groups.Target.Applier.SourceAuthority!.Read(old.Intent.Slot)!.RetiredAll).IsTrue();

            var cluster = old.ClusterId;
            var reverse = new CatalogTransferCommand(CatalogTransferAction.Claim, old.Intent.Slot, 0, 0, from.GroupId, old.Intent.Source, from.Epoch);
            var claimed = (await metadata.CommitCatalogAsync(Command(cluster, reverse), token)).Transfers[0];
            var leaders = (groups.Source, groups.Target);
            var split = await Planning.PlanAsync(groups.Source, claimed, token);
            _ = await Assert.That(split).IsNotNull();
            var first = await StartIntervalAsync(metadata, leaders, claimed, split, cluster, token);
            await VerifyRefusedAsync(clients.Source, key, token);
            await VerifyWriteAsync(clients.Source, "z{handoff}", token);
            var prefix = await ActivateAsync(metadata, leaders, first, await CopyFrozenImageAsync(groups, first, token), token);
            var remaining = prefix.Transfers[0];
            _ = await Assert.That(remaining.Cursor).IsEqualTo(split);
            var upper = await Planning.PlanAsync(groups.Source, remaining, token);
            _ = await Assert.That(upper).IsNull();
            var freeze = await StartIntervalAsync(metadata, leaders, remaining, upper, cluster, token);
            await VerifyRefusedAsync(clients.Source, "z{handoff}", token);
            await VerifyActivationGenerationAsync(groups.Source, earlier.Forward, false);
            await VerifyWriteAsync(clients.Target, "0{handoff}", token);
            var copy = await CopyFrozenImageAsync(groups, freeze, token);
            var complete = await ActivateAsync(metadata, leaders, freeze, copy, token);
            var owner = complete.Slots!.Find(old.Intent.Slot);
            _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((old.Intent.Source, from.Epoch + 1));
            await WaitCatalogAsync(groups.Target, complete.Revision, token);

            _ = await Assert.That(await groups.Target.CommitSourceHandoffAsync(old, token)).IsNull();
            var restored = await clients.Target.GetValueAsync(new GetValueAsyncRequest { CacheName = replacement.CacheName, Key = key }, cancellationToken: token);
            _ = await Assert.That(restored.Value!.StringValue).IsEqualTo(value);
            var latest = CreateWrite(key);
            latest.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = AfterReverse } };
            _ = await clients.Target.SetEntryAsync(latest, cancellationToken: token);
            return owner;
        }

        internal static async Task VerifyActivationGenerationAsync(ReplicaGroupCommitter replica, ActivatedPrefix prefix, bool active)
        {
            var authority = ThrowHelper.Required(replica.Applier.Owners as ISlotEpochAuthority, "Missing the catalog epoch authority.");
            var decision = prefix.Activated.ActivationDecisionIndex;
            var intent = prefix.Freeze.Intent;
            var allowed = authority.CanApplyActivation(intent, decision, "default", "0{handoff}");
            _ = await Assert.That(allowed == active).IsTrue();
            _ = await Assert.That(authority.CanApplyActivation(intent, ulong.MaxValue, "default", "0{handoff}")).IsNull();
        }

        internal static async Task VerifyPrefixCopiesAsync((ServerApplication First, ServerApplication Second) hosts, Guid owner, CancellationToken token)
        {
            foreach (var host in new[] { hosts.First, hosts.Second })
            {
                var local = host.Services.Require<OwnerCache>().Value;
                var entry = await local.GetEntryAsync(new CacheKey("default", "0{handoff}"), token);
                _ = await Assert.That(entry?.ReplicaOrigin.Group == owner).IsTrue();
                _ = await Assert.That(StoredValueProbe.Text(entry?.Value)).IsEqualTo("catalog-ready");
            }
        }

        internal static async Task VerifyAfterRestartAsync(
            (ServerApplication First, ServerApplication Second) hosts, (Uri First, Uri Second) native, ReverseRecovery expected, CancellationToken token)
        {
            var state = hosts.First.Services.Require<CatalogHostState>();
            var slot = expected.Prefix.Freeze.Intent.Slot;
            await (State: state, Slot: slot, expected.Owner.Epoch).WaitUntilAsync(
                static check => check.State.Current?.Slots?.Find(check.Slot).Epoch >= check.Epoch,
                TimeSpan.FromSeconds(40),
                TimeProvider.System,
                token);
            var view = state.Current!;
            var recovered = view.Slots!.Find(slot);
            _ = await Assert.That((recovered.GroupId, recovered.Epoch)).IsEqualTo((expected.Owner.GroupId, expected.Owner.Epoch));

            var registries = (hosts.First.Services.Require<ReplicaGroupCommitters>(), hosts.Second.Services.Require<ReplicaGroupCommitters>());
            var (current, first) = await AuthorizedAsync(registries, recovered.GroupId.ToString("N"), token);
            var (former, _) = await AuthorizedAsync(registries, expected.Prefix.Freeze.Intent.Target.ToString("N"), token);
            await WaitCatalogAsync(current, view.Revision, token);
            await WaitCatalogAsync(former, view.Revision, token);

            using var channel = CreateBinaryChannel(first ? native.First : native.Second);
            var client = new CacheWireClient(channel);
            const string key = "a{handoff}";
            var read = new GetValueAsyncRequest { CacheName = "default", Key = key };
            _ = await Assert.That((await client.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo(AfterReverse);
            await VerifyActivationGenerationAsync(former, expected.Prefix, false);
            await VerifyPrefixCopiesAsync(hosts, expected.Owner.GroupId, token);
            await ReplayDiscardedRecordsAsync((current, former), expected, token);
            _ = await Assert.That((await client.GetValueAsync(read, cancellationToken: token)).Value?.StringValue).IsEqualTo(AfterReverse);
            foreach (var writtenDuringFreeze in new[] { "0{handoff}", "z{handoff}" })
            {
                var saved = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = "default", Key = writtenDuringFreeze }, cancellationToken: token);
                _ = await Assert.That((saved.Found, saved.Value?.StringValue)).IsEqualTo((true, "catalog-ready")).Because(writtenDuringFreeze);
            }

            await GapWrites.VerifyAsync(client, token);
            await HandoffExpiry.VerifyMissingAsync(client, token);
        }

        private static async Task ReplayDiscardedRecordsAsync(
            (ReplicaGroupCommitter Restored, ReplicaGroupCommitter Former) owners, ReverseRecovery expected, CancellationToken token)
        {
            var prefix = expected.Prefix;
            var freeze = prefix.Freeze;
            var ready = prefix.Activated;
            var decision = ready.ActivationDecisionIndex;
            var oldActivation = new ReplicaTargetStageRecord(
                1,
                freeze.ClusterId,
                default,
                ReplicaTargetStageAction.Activate,
                freeze.Intent,
                ready.SourceFreeze,
                ready.ChunkCount,
                Digest: ready.Digest,
                ActivationDecisionIndex: decision,
                SealedAt: ready.Ready);
            var oldRetirement = freeze with
            {
                Action = ReplicaSourceHandoffAction.Retire,
                DecisionIndex = decision,
                Freeze = freeze.Position,
                Ready = ready.Ready,
                Activation = ready.LastPosition,
            };
            _ = await Assert.That(await owners.Restored.CommitSourceHandoffAsync(expected.Aborted, token)).IsNull();
            _ = await Assert.That(await owners.Former.CommitTargetStageAsync(oldActivation, token)).IsNull();
            _ = await Assert.That(await owners.Restored.CommitSourceHandoffAsync(oldRetirement, token)).IsNull();
            _ = await Assert.That(await ReplicaSourceImageCopy.ReleaseAsync(owners.Restored, prefix.SourceImage, freeze.ClusterId, decision, token)).IsNull();
        }
    }

    private static class NativeDirect
    {
        internal static async Task<UpdateAsyncRequest> VerifyAsync(
            ((ServerApplication Host, Uri Endpoint) Serving, (ServerApplication Host, Uri Endpoint) Follower) hosts,
            (string Key, int Slot, CatalogSlotRange Range) route,
            CancellationToken token)
        {
            var group = route.Range.GroupId.ToString("N");
            var table = hosts.Serving.Host.Services.Require<IGroupLeaderTable>();
            _ = await Assert.That(table.HasLocalAuthority(group, out var term)).IsTrue();
            var followerLeaders = hosts.Follower.Host.Services.Require<IGroupLeaderTable>();
            await (followerLeaders, group, term).WaitUntilAsync(
                static state => state.followerLeaders.TryGetLeader(state.group, out var candidate) && candidate.Term == state.term,
                token);
            var hint = new ClusterDirectHint(group, route.Range.Epoch, term);
            using var follower = CreateBinaryChannel(hosts.Follower.Endpoint);
            using var leader = CreateBinaryChannel(hosts.Serving.Endpoint);
            var write = CreateWrite(route.Key);
            var request = new ClusterDirectCall { Operation = BinaryOperation.SetEntry, Hint = hint, PayloadMessage = write };
            var forwarded = follower.ExchangeAsync(BinaryOperation.ClusterCall, request, SetAsyncResponse.Parser, null, token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(forwarded, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((FrameStatus.FailedPrecondition, ClusterNativeRedirect.Detail));
            _ = await Assert.That(error.Error.Trailers.Count).IsEqualTo(1);
            var trailer = error.Error.Trailers[0];
            _ = await Assert.That(trailer.Key).IsEqualTo(ClusterNativeRedirect.Trailer);
            var redirect = ClusterNativeRedirect.Parser.ParseBorrowed(trailer.Binary);
            _ = await Assert.That((redirect.Hint.Range!.Hash, redirect.Hint, redirect.Address)).IsEqualTo((RangePartitioner.Hash(route.Key), hint with { Range = redirect.Hint.Range }, hosts.Serving.Endpoint.AbsoluteUri));

            await RejectUnobservedTermAsync(follower, request, token);

            var readRequest = new GetValueAsyncRequest { CacheName = write.CacheName, Key = write.Key };
            var client = new CacheWireClient(leader);
            var missing = await client.GetValueAsync(readRequest, cancellationToken: token);
            _ = await Assert.That(missing.Found).IsFalse();
            _ = await leader.ExchangeAsync(BinaryOperation.ClusterCall, request, SetAsyncResponse.Parser, null, token);
            var read = await client.GetValueAsync(readRequest, cancellationToken: token);
            _ = await Assert.That(read.Value!.StringValue).IsEqualTo("catalog-ready");
            return await ReadCompareRequestAsync(client, route.Key, token);
        }

        private static async Task<UpdateAsyncRequest> ReadCompareRequestAsync(CacheWireClient client, string key, CancellationToken token)
        {
            const string cache = "default";
            var read = await client.GetEntryAsync(new GetEntryAsyncRequest { CacheName = cache, Key = key }, cancellationToken: token);
            _ = await Assert.That(read.EntryVersion).IsNotNull();
            return new UpdateAsyncRequest
            {
                CacheName = cache,
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "unexpected-version-write" } },
                ExpectedVersion = read.EntryVersion,
            };
        }

        private static async Task RejectUnobservedTermAsync(PublicBinaryChannel follower, ClusterDirectCall known, CancellationToken token)
        {
            var ahead = new ClusterDirectCall
            {
                Operation = known.Operation,
                Hint = known.Hint with { Term = known.Hint.Term + 1 },
                PayloadMessage = known.PayloadMessage,
            };
            var sent = follower.ExchangeAsync(BinaryOperation.ClusterCall, ahead, SetAsyncResponse.Parser, null, token);
            var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(sent, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((refused.StatusCode, refused.Message)).IsEqualTo((FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable));
        }
    }

    private static class Planning
    {
        private const string CacheName = "byte-plan";

        internal static Guid OtherGroup(CatalogGroupDirectory groups, Guid source)
        {
            foreach (var placement in groups.Placements)
            {
                if (placement.Plan.GroupId != source && placement.Proof != null)
                    return placement.Plan.GroupId;
            }

            throw new InvalidOperationException("The catalog did not publish a second ready group.");
        }

        internal static async Task<HandoffBoundary?> PlanAsync(ReplicaGroupCommitter source, CatalogTransferClaim claim, CancellationToken token)
        {
            _ = await Assert.That(source.Registry.TryGetLog(source.GroupId, out var log)).IsTrue();
            var remaining = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, 0, claim.Cursor, null);
            return await source.SourceImageCopy!.PlanUpperAsync(log!, remaining, token);
        }

        internal static async Task VerifyByteBudgetAsync(
            (ServerApplication First, ServerApplication Second) hosts, (Uri First, Uri Second) native, CancellationToken token)
        {
            var view = hosts.First.Services.Require<CatalogHostState>().Current!;
            var slot = RedisHashSlot.GetSlot(Key(0));
            var owner = view.Slots!.Find(slot);
            var target = OtherGroup(view.Groups!, owner.GroupId);
            var committers = (hosts.First.Services.Require<ReplicaGroupCommitters>(), hosts.Second.Services.Require<ReplicaGroupCommitters>());
            var (leader, first) = await AuthorizedAsync(committers, owner.GroupId.ToString("N"), token);
            using var channel = CreateBinaryChannel(first ? native.First : native.Second);
            _ = await Assert.That(leader.Registry.TryGetLog(leader.GroupId, out var log)).IsTrue();
            var remaining = new HandoffInterval(slot, owner.GroupId, target, owner.Epoch, 1, 0, null, null);
            var client = new CacheWireClient(channel);
            var write = CreateWrite(Key(0));
            write.CacheName = CacheName;
            _ = await client.SetEntryAsync(write, cancellationToken: token);
            var single = remaining with { Upper = await leader.SourceImageCopy!.PlanUpperAsync(log!, remaining, token) };
            _ = await Assert.That(HandoffInterval.Contains(single, CacheName, Encoding.UTF8.GetBytes(Key(0)))).IsTrue();
            _ = await Assert.That(HandoffInterval.Contains(single, CacheName, "z{byte-plan}"u8)).IsFalse();

            await WriteLargeKeysAsync(client, token);
            var upper = await leader.SourceImageCopy.PlanUpperAsync(log!, remaining, token);
            _ = await Assert.That(upper).IsEqualTo(HandoffBoundary.FromKey(CacheName, Encoding.UTF8.GetBytes(Key(6))));
            var tail = await leader.SourceImageCopy.PlanUpperAsync(log!, remaining with { Lower = upper }, token);
            _ = await Assert.That(tail).IsNull();
        }

        private static async Task WriteLargeKeysAsync(CacheWireClient client, CancellationToken token)
        {
            var value = new CacheValue { BinaryValue = new byte[1024 * 1024] };
            for (var i = 0; i < 10; i++)
            {
                var write = new SetEntryAsyncRequest
                {
                    CacheName = CacheName,
                    Key = Key(i),
                    OperationId = RpcOperationIdentity.New(),
                    Entry = new CacheEntryWire { Value = value },
                };
                _ = await client.SetEntryAsync(write, cancellationToken: token);
            }
        }

        private static string Key(int index) => string.Create(CultureInfo.InvariantCulture, $"batch-{index:D2}{{byte-plan}}");
    }

    private static class RespCutover
    {
        private const string Key = "a{resp-move}";
        private const string FrozenKey = "q{resp-move}";
        private const string UntouchedKey = "z{resp-move}";
        private const string BlockedWriteKey = "r{resp-move}";
        private const string BeforeRaceKey = "x-before{resp-move}";
        private const string AfterRaceKey = "x-after{resp-move}";
        private const int FrozenValueBytes = (2 * ReplicaTargetStageRecord.MaximumChunkBytes) + 17;
        private const string IsolatedCache = "isolated";

        internal static async Task VerifyAsync(
            (ServerApplication First, ServerApplication Second) hosts,
            (Uri First, Uri Second) native,
            Guid cluster,
            ReplicaNetworkFaults network,
            CancellationToken token)
        {
            var slot = RedisHashSlot.GetSlot(Key);
            var catalog = hosts.First.Services.Require<CatalogHostState>().Current!;
            var owner = catalog.Slots!.Find(slot);
            var registries = (hosts.First.Services.Require<ReplicaGroupCommitters>(), hosts.Second.Services.Require<ReplicaGroupCommitters>());
            var (metadata, metadataFirst) = await AuthorizedAsync(registries, CatalogLogCommand.GroupId, token);
            var (source, sourceFirst) = await AuthorizedAsync(registries, owner.GroupId.ToString("N"), token);
            var targetFirst = !sourceFirst;
            var participants = sourceFirst ? (hosts.First, hosts.Second) : (hosts.Second, hosts.First);
            var target = await SelectTargetAsync(catalog.Groups!, owner.GroupId, participants, network, token);
            var destination = Guid.ParseExact(target.GroupId, "N");
            var sourceUri = Endpoint(hosts, sourceFirst);
            var targetUri = Endpoint(hosts, targetFirst);
            await using var oldClient = await RespSocketProbe.ConnectAsync(sourceUri, token);
            await using var newClient = await RespSocketProbe.ConnectAsync(targetUri, token);
            _ = await Assert.That(await oldClient.SendAsync(token, "SET", Key, "shifted")).IsEqualTo("+OK");
            _ = await Assert.That(await oldClient.SendAsync(token, "SET", FrozenKey, new string('v', FrozenValueBytes))).IsEqualTo("+OK");
            _ = await Assert.That(await oldClient.SendAsync(token, "SET", UntouchedKey, "untouched-value")).IsEqualTo("+OK");
            await VerifyConditionalOwnersAsync((oldClient, newClient), false, token);
            await VerifyRespAtomicRemoveAsync(oldClient, token);
            var metadataEndpoint = metadataFirst ? native.First : native.Second;
            using var scan = CreateBinaryChannel(metadataEndpoint);
            var before = await ReadScanAsync(scan, cluster, token);
            _ = await Assert.That(before.Revision).IsGreaterThan(0UL);

            var claim = new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, destination, owner.Epoch);
            var planned = (await metadata.CommitCatalogAsync(Command(cluster, claim), token)).Transfers[0];
            var replica = (sourceFirst ? hosts.Second : hosts.First).Services.Require<ReplicaGroupRegistry>();
            _ = await Assert.That(replica.TryGetLog(source.GroupId, out var export)).IsTrue();
            var peers = (Source: source, Target: target, ExportReplica: export!);
            var wrongCatalog = (targetFirst ? hosts.Second : hosts.First).Services.Require<CatalogHostState>();
            var endpoints = (Metadata: metadataEndpoint, PriorRevision: before.Revision, Target: targetUri, Wrong: Endpoint(hosts, !targetFirst), WrongCatalog: wrongCatalog);
            var sourceHost = sourceFirst ? hosts.First : hosts.Second;
            var targetHost = targetFirst ? hosts.First : hosts.Second;
            var direct = (
                Source: (Endpoint: sourceFirst ? native.First : native.Second, Hint: DirectHint(sourceHost, source, planned.Epoch)),
                Target: (Endpoint: targetFirst ? native.First : native.Second, Hint: DirectHint(targetHost, target, planned.Epoch) with { Asking = true }));
            var expiry = await StoreIsolatedAsync((direct.Source.Endpoint, sourceHost), token);
            var connections = (Resp: (Source: oldClient, Target: newClient), Direct: direct);
            await VerifySplitThenMovedAsync(metadata, peers, planned, cluster, endpoints, connections, token);
            var targetExpiry = await ReadIsolatedExpiryAsync((direct.Target.Endpoint, targetHost), token);
            _ = await Assert.That(targetExpiry.Ticks).IsEqualTo(expiry.Ticks);
        }

        private static async Task VerifyFrozenScanAsync(Uri metadata, Guid cluster, ulong priorRevision, CancellationToken token)
        {
            var expired = ReadScanAtAsync(metadata, cluster, token, priorRevision);
            var stale = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(expired, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((stale.StatusCode, stale.Message)).IsEqualTo(
                (FrameStatus.FailedPrecondition, ClusterScanContract.RevisionChangedDetail));

            var current = ReadScanAtAsync(metadata, cluster, token);
            var frozen = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(current, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((frozen.StatusCode, frozen.Message)).IsEqualTo(
                (FrameStatus.Aborted, ClusterScanContract.TransferActiveDetail));
        }

        private static async Task VerifyCompletedScanAsync(
            (Uri Metadata, Uri Target) endpoints, (Guid Cluster, ulong Revision, string Group) active, CancellationToken token)
        {
            using var metadata = CreateBinaryChannel(endpoints.Metadata);
            using var target = CreateBinaryChannel(endpoints.Target);
            var revision = await ReadScanAsync(metadata, active.Cluster, token, active.Revision);
            _ = await Assert.That(revision.Revision).IsEqualTo(active.Revision);
            var page = await ReadScanAsync(target, active.Cluster, token, active.Revision, active.Group);
            _ = await Assert.That(page.Revision).IsEqualTo(active.Revision);
            _ = await Assert.That(page.Keys.Contains(Key)).IsTrue();
            _ = await Assert.That(page.Keys.Contains(FrozenKey)).IsTrue();
            _ = await Assert.That(page.Keys.Contains(UntouchedKey)).IsTrue();
            _ = await Assert.That(page.Keys.Contains(BlockedWriteKey)).IsFalse();
        }

        private static async Task<ClusterScanResponse> ReadScanAtAsync(
            Uri endpoint, Guid cluster, CancellationToken token, ulong revision = 0)
        {
            using var channel = CreateBinaryChannel(endpoint);
            return await ReadScanAsync(channel, cluster, token, revision);
        }

        private static Task<ClusterScanResponse> ReadScanAsync(
            PublicBinaryChannel channel, Guid cluster, CancellationToken token, ulong revision = 0, string group = "")
        {
            var request = new ClusterScanRequest
            {
                CacheName = "resp",
                ClusterId = cluster.ToString("N"),
                GroupId = group,
                Revision = revision,
                Limit = 16,
            };
            return channel.ExchangeAsync(BinaryOperation.ClusterScan, request, ClusterScanResponse.Parser, null, token);
        }

        private static Uri Endpoint((ServerApplication First, ServerApplication Second) hosts, bool first) =>
            (first ? hosts.First : hosts.Second).Services.Require<NativeClientService>().RespUri!;

        private static async Task<DateTime> StoreIsolatedAsync((Uri Endpoint, ServerApplication Host) node, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(node.Endpoint);
            var client = new CacheWireClient(channel);
            var expiry = TimeProvider.System.GetUtcNow().UtcDateTime.AddMinutes(10);
            var write = new SetEntryAsyncRequest
            {
                CacheName = IsolatedCache,
                Key = Key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "isolated-value" }, ExpiresUtc = expiry },
            };
            _ = await client.SetEntryAsync(write, cancellationToken: token);
            var stored = await ReadIsolatedExpiryAsync(node, token);
            _ = await Assert.That(Math.Abs(stored.Ticks - expiry.Ticks)).IsLessThan(TimeSpan.TicksPerMillisecond);
            return stored;
        }

        private static async Task<DateTime> ReadIsolatedExpiryAsync((Uri Endpoint, ServerApplication Host) node, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(node.Endpoint);
            var request = new GetEntryAsyncRequest { CacheName = IsolatedCache, Key = Key };
            var response = await new CacheWireClient(channel).GetEntryAsync(request, cancellationToken: token);
            _ = await Assert.That((response.Found, response.Entry?.Value?.StringValue)).IsEqualTo((true, "isolated-value"));
            _ = await Assert.That(response.Remaining > TimeSpan.Zero).IsTrue();
            var stored = await node.Host.Services.Require<OwnerCache>().Value.GetEntryAsync(new CacheKey(IsolatedCache, Key), token);
            _ = await Assert.That(stored?.ExpiresUtc).IsNotNull();
            return ThrowHelper.Required(stored, "Missing stored entry.").ExpiresUtc.GetValueOrDefault();
        }

        private static ClusterDirectHint DirectHint(ServerApplication host, ReplicaGroupCommitter owner, ulong epoch)
        {
            var leaders = host.Services.Require<IGroupLeaderTable>();
            return leaders.HasLocalAuthority(owner.GroupId, out var term)
                ? new ClusterDirectHint(owner.GroupId, epoch, term)
                : throw new InvalidOperationException("The data group leader lost authority before the handoff.");
        }

        private static async Task VerifySplitThenMovedAsync(
            ReplicaGroupCommitter metadata,
            (ReplicaGroupCommitter Source, ReplicaGroupCommitter Target, IFollowerLog ExportReplica) peers,
            CatalogTransferClaim planned,
            Guid cluster,
            (Uri Metadata, ulong PriorRevision, Uri Target, Uri Wrong, CatalogHostState WrongCatalog) endpoints,
            ((RespSocketProbe Source, RespSocketProbe Target) Resp,
                ((Uri Endpoint, ClusterDirectHint Hint) Source, (Uri Endpoint, ClusterDirectHint Hint) Target) Direct) clients,
            CancellationToken token)
        {
            var leaders = (peers.Source, peers.Target);
            var deletion = await CommitAtomicBeforeMoveAsync(clients.Direct.Source, token);
            var upper = HandoffBoundary.FromKey("resp", "m{resp-move}"u8);
            var next = await StartIntervalAsync(metadata, leaders, planned, upper, cluster, token);
            var first = await CopyFrozenImageAsync(peers, next, token);
            _ = await Assert.That(first.Source.ChunkCount).IsEqualTo(1);
            var partial = await ActivateAsync(metadata, leaders, next, first, token);
            await WaitCatalogAsync(leaders.Source, partial.Revision, token);
            await WaitCatalogAsync(leaders.Target, partial.Revision, token);
            await VerifySplitClientsAsync(clients, endpoints.Target, planned.Slot, token);
            await VerifyAtomicReplayAfterMoveAsync(clients.Direct.Target, deletion, token);

            var middleBoundary = HandoffBoundary.FromKey("resp", "t{resp-move}"u8);
            var middle = await StartIntervalAsync(metadata, leaders, partial.Transfers[0], middleBoundary, cluster, token);
            await Task.WhenAll(
                VerifyFrozenScanAsync(endpoints.Metadata, cluster, endpoints.PriorRevision, token),
                VerifyHeldRespAsync(clients.Resp, token));
            await VerifyHeldNativeAsync(clients.Direct, token);
            await VerifyFrozenOwnersAsync(clients.Resp, token);
            var middleImage = await CopyFrozenImageAsync(peers, middle, token);
            _ = await Assert.That(middleImage.Target.Ready).IsNotNull();
            _ = await Assert.That(middleImage.Target.ChunkCount).IsEqualTo(3);
            await VerifyFrozenOwnersAsync(clients.Resp, token);
            var nextPartial = await ActivateAsync(
                metadata, leaders, middle, middleImage, token, stopping => VerifyFrozenOwnersAsync(clients.Resp, stopping));

            var last = await StartIntervalAsync(metadata, leaders, nextPartial.Transfers[0], null, cluster, token);
            var final = await CopyFrozenImageAsync(peers, last, token);
            var complete = await ActivateAsync(metadata, leaders, last, final, token);
            await WaitCatalogAsync(leaders.Source, complete.Revision, token);
            await WaitCatalogAsync(leaders.Target, complete.Revision, token);
            await VerifyCompletedScanAsync((endpoints.Metadata, clients.Direct.Target.Endpoint), (cluster, complete.Revision, leaders.Target.GroupId), token);
            await (endpoints.WrongCatalog, complete.Revision).WaitUntilAsync(
                static state => state.WrongCatalog.Current?.Revision >= state.Revision,
                token);
            await using var obsolete = await RespSocketProbe.ConnectAsync(endpoints.Wrong, token);
            var moved = string.Create(CultureInfo.InvariantCulture, $"-MOVED {planned.Slot} {endpoints.Target.Host}:{endpoints.Target.Port}");
            _ = await Assert.That(await obsolete.SendAsync(token, "GET", Key)).IsEqualTo(moved);
            _ = await Assert.That(await clients.Resp.Target.SendAsync(token, "GET", Key)).IsEqualTo("moved-native");
            var recovered = await clients.Resp.Target.SendAsync(token, "GET", FrozenKey);
            _ = await Assert.That(recovered.AsSpan().SequenceEqual(new string('v', FrozenValueBytes))).IsTrue();
            _ = await Assert.That(await clients.Resp.Target.SendAsync(token, "GET", UntouchedKey)).IsEqualTo("untouched-native");
            _ = await Assert.That(await clients.Resp.Target.SendAsync(token, "GET", BlockedWriteKey)).IsEqualTo("$-1");
            _ = await Assert.That(await clients.Resp.Target.SendAsync(token, "GET", BeforeRaceKey)).IsEqualTo("source");
            await VerifyConditionalOwnersAsync(clients.Resp, true, token);
        }

        private static async Task<ReplicaGroupCommitter> SelectTargetAsync(
            CatalogGroupDirectory groups, Guid owner, (ServerApplication Source, ServerApplication Target) hosts, ReplicaNetworkFaults network, CancellationToken token)
        {
            var opposite = hosts.Target.Services.Require<ReplicaGroupCommitters>();
            var incumbent = hosts.Source.Services.Require<ReplicaGroupCommitters>();
            await (groups, owner, opposite, incumbent).WaitUntilAsync(
                static state => FindOppositeLeader(state.groups, state.owner, state.opposite) != null ||
                                FindOppositeLeader(state.groups, state.owner, state.incumbent) != null,
                token);
            var selected = FindOppositeLeader(groups, owner, opposite);
            if (selected != null)
                return selected;

            var current = ThrowHelper.Required(FindOppositeLeader(groups, owner, incumbent), "No destination group has authority.");
            network.AdmitOnlyCandidate(current.GroupId, hosts.Target.Services.Require<CatalogHostState>().LocalNodeId);
            try
            {
                await ElectDestinationAsync(hosts, current, token);
                await (opposite, current.GroupId).WaitUntilAsync(static state => state.opposite.FindAuthorized(state.GroupId) != null, token);
                return ThrowHelper.Required(opposite.FindAuthorized(current.GroupId), "The destination lost authority during test setup.");
            }
            finally
            {
                network.RestoreCandidates();
            }
        }

        private static async Task ElectDestinationAsync(
            (ServerApplication Source, ServerApplication Target) hosts, ReplicaGroupCommitter leader, CancellationToken token)
        {
            await CatalogRespDiscoveryHostingTests.WaitForSharedPrefixAsync(hosts.Source.Services, hosts.Target.Services, leader.GroupId, token);
            var registry = hosts.Target.Services.Require<ReplicaGroupRegistry>();
            _ = await Assert.That(registry.TryGetLog(leader.GroupId, out var copy)).IsTrue();
            var tenure = ThrowHelper.Required(leader.Tenure, "The destination has no incumbent leadership.");
            var follower = registry.StateFor(leader.GroupId);
            await (Copy: copy!, Follower: follower, tenure.Term, LeaderId: leader.Probe.SelfId).WaitUntilValueAsync(
                static async (state, stopping) =>
                {
                    var status = await state.Copy.GetStatusAsync(stopping);
                    var route = state.Follower.ReadRoute();
                    return status is { MemberState: GroupMemberState.Complete, Readiness: FollowerLogReadiness.Ready } &&
                           route.Term == state.Term && string.Equals(route.Known.NodeId, state.LeaderId, StringComparison.Ordinal);
                },
                token);
            var (_, header) = leader.Probe.BuildMembership(tenure.Term);
            leader.Election?.Voting.YieldLeadership(tenure.Term);
            var gateway = hosts.Source.Services.Require<IReplicaVoteGateway>();
            var followerStatus = await copy!.GetStatusAsync(token);
            var voting = ThrowHelper.Required(followerStatus.VotingConfiguration, "The dynamic destination must have its committed voting configuration.");
            await gateway.SendTransferAsync(
                hosts.Target.Services.Require<CatalogHostState>().LocalNodeId,
                header with { EffectiveVoting = voting },
                token);
        }

        private static ReplicaGroupCommitter? FindOppositeLeader(CatalogGroupDirectory groups, Guid owner, ReplicaGroupCommitters opposite)
        {
            foreach (var placement in groups.Placements)
            {
                if (placement.Plan.GroupId != owner && opposite.FindAuthorized(placement.Plan.StorageId) is { } leader)
                    return leader;
            }

            return null;
        }

        private static async Task VerifyConditionalOwnersAsync(
            (RespSocketProbe Source, RespSocketProbe Target) clients, bool targetOwns, CancellationToken token)
        {
            var key = targetOwns ? AfterRaceKey : BeforeRaceKey;
            var source = clients.Source.SendAsync(token, "SET", key, "source", "NX");
            var target = clients.Target.SendPipelineAsync([["ASKING"], ["SET", key, "target", "NX"]], token);
            await Task.WhenAll(source, target);
            var targetReplies = await target;
            var sourceReply = await source;
            _ = await Assert.That(targetReplies[0]).IsEqualTo("+OK");
            var winner = targetOwns ? targetReplies[1] : sourceReply;
            var refused = targetOwns ? sourceReply : targetReplies[1];
            _ = await Assert.That(winner).IsEqualTo("+OK");
            _ = await Assert.That(refused).StartsWith("-MOVED", StringComparison.Ordinal);
            var reader = targetOwns ? clients.Target : clients.Source;
            _ = await Assert.That(await reader.SendAsync(token, "GET", key)).IsEqualTo(targetOwns ? "target" : "source");
        }

        private static async Task VerifyFrozenOwnersAsync((RespSocketProbe Source, RespSocketProbe Target) clients, CancellationToken token)
        {
            var source = clients.Source.SendPipelineAsync([["GET", FrozenKey], ["SET", BlockedWriteKey, "source", "NX"]], token);
            var target = clients.Target.SendPipelineAsync([["ASKING"], ["GET", FrozenKey], ["ASKING"], ["SET", BlockedWriteKey, "target", "NX"]], token);
            _ = await Task.WhenAll(source, target);
            var sourceReplies = await source;
            _ = await Assert.That(sourceReplies[0]).StartsWith("-TRYAGAIN", StringComparison.Ordinal);
            _ = await Assert.That(sourceReplies[1]).StartsWith("-TRYAGAIN", StringComparison.Ordinal);

            var targetReplies = await target;
            _ = await Assert.That((targetReplies[0], targetReplies[2])).IsEqualTo(("+OK", "+OK"));
            _ = await Assert.That(IsFrozenOrRedirected(targetReplies[1])).IsTrue();
            _ = await Assert.That(IsFrozenOrRedirected(targetReplies[3])).IsTrue();
        }

        private static bool IsFrozenOrRedirected(string? response) =>
            response?.StartsWith("-TRYAGAIN", StringComparison.Ordinal) == true ||
            response?.StartsWith("-MOVED", StringComparison.Ordinal) == true;

        private static async Task VerifyHeldRespAsync((RespSocketProbe Source, RespSocketProbe Target) clients, CancellationToken token)
        {
            var moved = await clients.Target.SendPipelineAsync([["ASKING"], ["GET", Key], ["ASKING"], ["SET", Key, "moved-resp"]], token);
            _ = await Assert.That((moved[0], moved[1], moved[2], moved[3])).IsEqualTo(("+OK", "shifted", "+OK", "+OK"));
            _ = await Assert.That(await clients.Source.SendAsync(token, "GET", FrozenKey)).StartsWith("-TRYAGAIN", StringComparison.Ordinal);
            _ = await Assert.That(await clients.Source.SendAsync(token, "SET", FrozenKey, "refused-resp")).StartsWith("-TRYAGAIN", StringComparison.Ordinal);
            _ = await Assert.That(await clients.Source.SendAsync(token, "GET", UntouchedKey)).IsEqualTo("untouched-value");
            _ = await Assert.That(await clients.Source.SendAsync(token, "SET", UntouchedKey, "untouched-resp")).IsEqualTo("+OK");
        }

        private static async Task VerifyHeldNativeAsync(
            ((Uri Endpoint, ClusterDirectHint Hint) Source, (Uri Endpoint, ClusterDirectHint Hint) Target) direct,
            CancellationToken token)
        {
            using var source = CreateBinaryChannel(direct.Source.Endpoint);
            using var target = CreateBinaryChannel(direct.Target.Endpoint);
            var moved = await ReadDirectAsync(target, in direct.Target.Hint, Key, token);
            _ = await Assert.That(Encoding.UTF8.GetString(moved.Value!.BinaryValue.Span)).IsEqualTo("moved-resp");
            _ = await WriteDirectAsync(target, in direct.Target.Hint, Key, "moved-native", token);

            var timeout = TimeSpan.FromSeconds(10);
            var read = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                ReadDirectAsync(source, in direct.Source.Hint, FrozenKey, token), timeout, TimeProvider.System, token);
            var write = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                WriteDirectAsync(source, in direct.Source.Hint, FrozenKey, "refused-native", token), timeout, TimeProvider.System, token);
            _ = await Assert.That((read.StatusCode, read.Message)).IsEqualTo((FrameStatus.Unavailable, ClusterNativeRedirect.Retry));
            _ = await Assert.That((write.StatusCode, write.Message)).IsEqualTo((FrameStatus.Unavailable, ClusterNativeRedirect.Retry));

            var untouched = await ReadDirectAsync(source, in direct.Source.Hint, UntouchedKey, token);
            _ = await Assert.That(Encoding.UTF8.GetString(untouched.Value!.BinaryValue.Span)).IsEqualTo("untouched-resp");
            _ = await WriteDirectAsync(source, in direct.Source.Hint, UntouchedKey, "untouched-native", token);
        }

        private static Task<GetValueAsyncResponse> ReadDirectAsync(PublicBinaryChannel channel, in ClusterDirectHint hint, string key, CancellationToken token)
        {
            var read = new GetValueAsyncRequest { CacheName = "resp", Key = key };
            var direct = new ClusterDirectCall { Operation = BinaryOperation.GetValue, Hint = hint, PayloadMessage = read };
            return channel.ExchangeAsync(BinaryOperation.ClusterCall, direct, GetValueAsyncResponse.Parser, null, token);
        }

        private static Task<SetAsyncResponse> WriteDirectAsync(PublicBinaryChannel channel, in ClusterDirectHint hint, string key, string value, CancellationToken token)
        {
            var write = CreateWrite(key);
            write.CacheName = "resp";
            write.Entry = new CacheEntryWire { Value = new CacheValue { BinaryValue = Encoding.UTF8.GetBytes(value) } };
            var direct = new ClusterDirectCall { Operation = BinaryOperation.SetEntry, Hint = hint, PayloadMessage = write };
            return channel.ExchangeAsync(BinaryOperation.ClusterCall, direct, SetAsyncResponse.Parser, null, token);
        }

        private static async Task VerifyRespAtomicRemoveAsync(RespSocketProbe source, CancellationToken token)
        {
            const string first = "b{resp-move}";
            const string second = "c{resp-move}";
            _ = await Assert.That(await source.SendAsync(token, "SET", first, "b")).IsEqualTo("+OK");
            _ = await Assert.That(await source.SendAsync(token, "SET", second, "c")).IsEqualTo("+OK");
            _ = await Assert.That(await source.SendAsync(token, "DEL", first, "{another-slot}")).StartsWith("-CROSSSLOT", StringComparison.Ordinal);
            _ = await Assert.That(await source.SendAsync(token, "GET", first)).IsEqualTo("b");
            _ = await Assert.That(await source.SendAsync(token, "DEL", first, second, first)).IsEqualTo(":2");
            _ = await Assert.That(await source.SendAsync(token, "DEL", second, first)).IsEqualTo(":0");
        }

        private static async Task VerifySplitClientsAsync(
            ((RespSocketProbe Source, RespSocketProbe Target) Resp,
                ((Uri Endpoint, ClusterDirectHint Hint) Source, (Uri Endpoint, ClusterDirectHint Hint) Target) Direct) clients,
            Uri endpoint,
            int slot,
            CancellationToken token)
        {
            await VerifyAskingAsync(clients.Resp, endpoint, slot, token);
            var sourceResp = clients.Resp.Source.SendAsync(token, "DEL", Key, UntouchedKey);
            var targetResp = clients.Resp.Target.SendPipelineAsync([["ASKING"], ["DEL", Key, UntouchedKey]], token);
            _ = await Assert.That(await sourceResp).StartsWith("-TRYAGAIN", StringComparison.Ordinal);
            var replies = await targetResp;
            _ = await Assert.That(replies[0]).IsEqualTo("+OK");
            _ = await Assert.That(replies[1]).StartsWith("-TRYAGAIN", StringComparison.Ordinal);

            using var source = CreateBinaryChannel(clients.Direct.Source.Endpoint);
            using var target = CreateBinaryChannel(clients.Direct.Target.Endpoint);
            var stale = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                RemoveDirectAsync(source, in clients.Direct.Source.Hint, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
            var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                RemoveDirectAsync(target, in clients.Direct.Target.Hint, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((stale.StatusCode, stale.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
            _ = await Assert.That((refused.StatusCode, refused.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));

            var movedValue = await ReadDirectAsync(target, in clients.Direct.Target.Hint, Key, token);
            var keptValue = await ReadDirectAsync(source, in clients.Direct.Source.Hint, UntouchedKey, token);
            _ = await Assert.That(Encoding.UTF8.GetString(movedValue.Value!.BinaryValue.Span)).IsEqualTo("shifted");
            _ = await Assert.That(Encoding.UTF8.GetString(keptValue.Value!.BinaryValue.Span)).IsEqualTo("untouched-value");
        }

        private static async Task<AtomicRemoveRequest> CommitAtomicBeforeMoveAsync((Uri Endpoint, ClusterDirectHint Hint) node, CancellationToken token)
        {
            const string first = "d{resp-move}";
            const string second = "e{resp-move}";
            using var channel = CreateBinaryChannel(node.Endpoint);
            _ = await WriteDirectAsync(channel, in node.Hint, first, "d", token);
            _ = await WriteDirectAsync(channel, in node.Hint, second, "e", token);
            var request = new AtomicRemoveRequest { CacheName = "resp", OperationId = RpcOperationIdentity.New(), Keys = { first, second } };
            _ = await Assert.That((await SendAtomicAsync(channel, in node.Hint, request, token)).Removed).IsEqualTo(2U);
            return request;
        }

        private static async Task VerifyAtomicReplayAfterMoveAsync(
            (Uri Endpoint, ClusterDirectHint Hint) node,
            AtomicRemoveRequest request,
            CancellationToken token)
        {
            using var channel = CreateBinaryChannel(node.Endpoint);
            _ = await Assert.That((await SendAtomicAsync(channel, in node.Hint, request, token)).Removed).IsEqualTo(2U);
            _ = await Assert.That((await ReadDirectAsync(channel, in node.Hint, request.Keys[0], token)).Found).IsFalse();
            _ = await Assert.That((await ReadDirectAsync(channel, in node.Hint, request.Keys[1], token)).Found).IsFalse();
        }

        private static Task<AtomicRemoveResponse> RemoveDirectAsync(PublicBinaryChannel channel, in ClusterDirectHint hint, CancellationToken token)
        {
            var request = new AtomicRemoveRequest { CacheName = "resp", OperationId = RpcOperationIdentity.New(), Keys = { Key, UntouchedKey } };
            return SendAtomicAsync(channel, in hint, request, token);
        }

        private static Task<AtomicRemoveResponse> SendAtomicAsync(
            PublicBinaryChannel channel, in ClusterDirectHint hint, AtomicRemoveRequest request, CancellationToken token)
        {
            var direct = new ClusterDirectCall { Operation = BinaryOperation.AtomicRemove, Hint = hint, PayloadMessage = request };
            return channel.ExchangeAsync(BinaryOperation.ClusterCall, direct, AtomicRemoveResponse.Parser, null, token);
        }

        private static async Task VerifyAskingAsync(
            (RespSocketProbe Source, RespSocketProbe Target) clients, Uri endpoint, int slot, CancellationToken token)
        {
            var ask = string.Create(CultureInfo.InvariantCulture, $"-ASK {slot} {endpoint.Host}:{endpoint.Port}");
            _ = await Assert.That(await clients.Source.SendAsync(token, "GET", Key)).IsEqualTo(ask);
            _ = await Assert.That(await clients.Target.SendAsync(token, "GET", Key)).IsEqualTo(ask);
            var replies = await clients.Target.SendPipelineAsync([["ASKING"], ["GET", Key], ["GET", Key]], token);
            _ = await Assert.That((replies[0], replies[1], replies[2])).IsEqualTo(("+OK", "shifted", ask));
            _ = await Assert.That(await clients.Target.SendAsync(token, "ASKING")).IsEqualTo("+OK");
            _ = await Assert.That(await clients.Target.SendAsync(token, "PING")).IsEqualTo("+PONG");
            _ = await Assert.That(await clients.Target.SendAsync(token, "GET", Key)).IsEqualTo(ask);
        }
    }

    private sealed class RespAskingCounters : IDisposable
    {
        private const string ReplyInstrument = "squirix_resp_cluster_ask_replies_total";
        private const string AskingInstrument = "squirix_resp_cluster_asking_requests_total";

        private readonly Meter _meter = new("handoff-ask-control");
        private readonly MeterListener _listener = new();
        private long _replies;
        private long _requests;

        internal RespAskingCounters()
        {
            _listener.InstrumentPublished = (instrument, listener) =>
            {
                if (ReferenceEquals(instrument.Meter, _meter) &&
                    (string.Equals(instrument.Name, ReplyInstrument, StringComparison.Ordinal) ||
                     string.Equals(instrument.Name, AskingInstrument, StringComparison.Ordinal)))
                    listener.EnableMeasurementEvents(instrument);
            };
            _listener.SetMeasurementEventCallback<long>((instrument, measurement, _, _) =>
            {
                if (string.Equals(instrument.Name, ReplyInstrument, StringComparison.Ordinal))
                    _ = Interlocked.Add(ref _replies, measurement);
                else
                    _ = Interlocked.Add(ref _requests, measurement);
            });
            _listener.Start();
        }

        public void Dispose()
        {
            _listener.Dispose();
            _meter.Dispose();
        }

        internal void Attach(TestServiceCollection services) =>
            _ = services.RemoveAll<OwnerRouteMetrics>().AddSingleton(new OwnerRouteMetrics(_meter));

        internal (long Replies, long Asking) Read() => (Interlocked.Read(ref _replies), Interlocked.Read(ref _requests));
    }

    private sealed class AdjustableClock : TimeProvider
    {
        private long _offsetTicks;

        public override DateTimeOffset GetUtcNow() => System.GetUtcNow().AddTicks(Volatile.Read(ref _offsetTicks));

        internal void SetOffset(TimeSpan offset) => Volatile.Write(ref _offsetTicks, offset.Ticks);
    }
}
