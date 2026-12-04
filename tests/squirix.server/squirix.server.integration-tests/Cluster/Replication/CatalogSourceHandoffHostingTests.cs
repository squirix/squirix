using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Binary;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>The source fence uses the same Raft path and native client call paths as a cache mutation.</summary>
public sealed class CatalogSourceHandoffHostingTests : NodeIntegrationTestBase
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
        var path = Path.Join(manifestDirectory, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            await using var first = await StartVoterAsync(ownedIdentity, (nodes[0], peers), path, firstDirectory, token);
            await using var second = await StartVoterAsync(ownedIdentity, (nodes[1], peers), path, secondDirectory, token);
            await VerifyHandoffAsync((first, second), (nodes[0].Uri, nodes[1].Uri), cluster, token);
        }
        finally
        {
            foreach (var node in nodes)
                ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
        }
    }

    private static async Task VerifyHandoffAsync(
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
        var target = OtherGroup(state.Groups!, owner.GroupId);
        var leaders = (hosts.First.Services.Require<ReplicaGroupCommitters>(), hosts.Second.Services.Require<ReplicaGroupCommitters>());
        var (metadata, _) = await AuthorizedAsync(leaders, CatalogLogCommand.GroupId, token);
        var intent = await BeginAsync(metadata, cluster, slot, owner, target, token);

        var (source, firstIsLeader) = await AuthorizedAsync(leaders, owner.GroupId.ToString("N"), token);
        using var channel = CreateBinaryChannel(firstIsLeader ? native.First : native.Second);
        var client = new CacheWireClient(channel);
        await VerifyWriteAsync(client, frozenKey, token);
        var removed = await RetainRemovedKeyAsync(client, source, token);
        var freeze = new ReplicaSourceHandoffRecord(1, cluster, default, ReplicaSourceHandoffAction.Freeze, intent);
        await WaitCatalogAsync(source, intent.AttemptIndex, token);
        await RefuseInventedCommandsAsync(source, freeze, token);
        var barrier = await source.CommitSourceHandoffAsync(freeze, token);
        _ = await Assert.That(barrier).IsNotNull();
        var targetGroup = target.ToString("N");
        var (targetLeader, targetIsFirst) = await AuthorizedAsync(leaders, targetGroup, token);
        await WaitCatalogAsync(targetLeader, intent.AttemptIndex, token);
        await SealOnTargetAsync(targetLeader, targetIsFirst ? hosts.Second : hosts.First, intent, barrier!.Value, removed, cluster, token);
        await VerifyRefusedAsync(client, frozenKey, token);
        await VerifyWriteAsync(client, availableKey, token);

        await AbortIntervalAsync(metadata, source, targetLeader, freeze, owner, token);
        await VerifyWriteAsync(client, frozenKey, token);
        await SealEmptyIntervalAsync(metadata, source, targetLeader, freeze, token);
    }

    private static async Task RefuseInventedCommandsAsync(ReplicaGroupCommitter source, ReplicaSourceHandoffRecord freeze, CancellationToken token)
    {
        var wider = freeze with { Intent = freeze.Intent with { Upper = null } };
        _ = await Assert.That(await source.CommitSourceHandoffAsync(wider, token)).IsNull();
        var prematureAbort = freeze with { Action = ReplicaSourceHandoffAction.Abort, DecisionIndex = freeze.Intent.AttemptIndex + 1 };
        _ = await Assert.That(await source.CommitSourceHandoffAsync(prematureAbort, token)).IsNull();
    }

    private static async Task AbortIntervalAsync(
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
    }

    private static async Task SealEmptyIntervalAsync(
        ReplicaGroupCommitter metadata,
        ReplicaGroupCommitter source,
        ReplicaGroupCommitter target,
        ReplicaSourceHandoffRecord prior,
        CancellationToken token)
    {
        var upper = new HandoffBoundary(prior.Intent.Upper!.Namespace, Convert.ToHexStringLower("a{handoff}"u8));
        var nextStart = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, prior.Intent.Slot, prior.Intent.ClaimIndex, 0, Upper: upper);
        var nextClaim = (await metadata.CommitCatalogAsync(Command(prior.ClusterId, nextStart), token)).Transfers[0];
        var next = prior.Intent with { AttemptIndex = nextClaim.Batch!.AttemptIndex, Upper = upper };
        await WaitCatalogAsync(source, next.AttemptIndex, token);
        await WaitCatalogAsync(target, next.AttemptIndex, token);
        var nextBarrier = (await source.CommitSourceHandoffAsync(prior with { Intent = next }, token))!.Value;
        var empty = new ReplicaTargetStageRecord(1, prior.ClusterId, default, ReplicaTargetStageAction.Seal, next, nextBarrier, Digest: ReplicaTargetStageDigest.Empty);
        _ = await Assert.That((await target.CommitTargetStageAsync(empty, token))!.Ready).IsNotNull();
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
        _ = await Assert.That(replicated.ChunkIndexes.AsSpan().SequenceEqual(ready.ChunkIndexes.AsSpan())).IsTrue();
        var image = new ReplicaHandoffImageReader(log, replicated);
        var replayed = (await image.ReadAsync(token))!.Value.Outcome!.Value;
        _ = await Assert.That((replayed.OperationId, replayed.LogIndex, replayed.Term)).IsEqualTo((removed.OperationId, removed.LogIndex, removed.Term));
        _ = await Assert.That(replayed.RoutingKey.Span.SequenceEqual(removed.RoutingKey.Span)).IsTrue();
        _ = await Assert.That(await image.ReadAsync(token)).IsNull();
    }

    private static async Task VerifyRefusedAsync(CacheWireClient client, string key, CancellationToken token)
    {
        var read = client.GetValueAsync(new GetValueAsyncRequest { CacheName = "default", Key = key }, cancellationToken: token);
        var readError = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(read, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        var write = client.SetEntryAsync(CreateWrite(key), cancellationToken: token);
        var writeError = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(write, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That((readError.StatusCode, readError.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
        _ = await Assert.That((writeError.StatusCode, writeError.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
    }

    private static async Task<HandoffInterval> BeginAsync(
        ReplicaGroupCommitter metadata, Guid cluster, int slot, CatalogSlotRange owner, Guid target, CancellationToken token)
    {
        var request = new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, target, owner.Epoch);
        var claimed = (await metadata.CommitCatalogAsync(Command(cluster, request), token)).Transfers[0];
        var upper = new HandoffBoundary(Convert.ToHexStringLower(Encoding.UTF8.GetBytes("default")), Convert.ToHexStringLower(Encoding.UTF8.GetBytes("m{handoff}")));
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

    private static Guid OtherGroup(CatalogGroupDirectory groups, Guid source)
    {
        foreach (var placement in groups.Placements)
        {
            if (placement.Plan.GroupId != source && placement.Proof != null)
                return placement.Plan.GroupId;
        }

        throw new InvalidOperationException("The catalog did not publish a second ready group.");
    }

    private static Task WaitCatalogAsync(ReplicaGroupCommitter committer, ulong revision, CancellationToken token) =>
        (Committer: committer, Revision: revision).WaitUntilAsync(static state => state.Committer.ReadCatalog?.Invoke()?.Revision >= state.Revision, token);

    private static CatalogLogCommand Command(Guid cluster, CatalogTransferCommand transfer) =>
        new(1, cluster, 0, 0, CatalogOperation.Transfer, null, null, null, Transfer: transfer);
}
