using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    internal static class RecycledSlot
    {
        internal static async Task<Uri> LeaderAsync((ServerApplication App, Uri Address)[] hosts, string group, CancellationToken token) =>
            (await FindLeaderAsync(hosts, group, null, token)).Address;

        internal static async Task<HandoffPeerRequest> ReturnAsync(
            (ServerApplication App, Uri Address)[] hosts, CatalogSlotRange owner, string key, CancellationToken token)
        {
            var slot = RedisHashSlot.GetSlot(key);
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            var target = Other(catalog.Current!.Groups!, owner.GroupId);
            byte[]? delayed = null;
            var first = await StartAsync(metadata, (slot, owner, target), null, token, request => delayed = request.ToByteArray());
            var captured = HandoffPeerRequest.Parser.ParseFrom(delayed!);
            _ = await Assert.That(captured.Intent.AttemptIndex).IsEqualTo(first.Transfers[0].Batch!.AttemptIndex);
            var away = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            var next = away.Slots!.Find(slot);
            _ = await Assert.That((next.GroupId, next.Epoch)).IsEqualTo((target, owner.Epoch + 1));
            _ = await StartAsync(metadata, (slot, next, owner.GroupId), null, token);
            var returned = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            var final = returned.Slots!.Find(slot);
            _ = await Assert.That((final.GroupId, final.Epoch)).IsEqualTo((owner.GroupId, owner.Epoch + 2));
            _ = await Assert.That(returned.Transfers.IsEmpty).IsTrue();
            _ = await Assert.That(await CompactCommittedPrefixAsync(metadata, token)).IsGreaterThanOrEqualTo(returned.Revision);
            return captured;
        }

        internal static async Task ReplayAsync(
            (ServerApplication App, Uri Address)[] hosts, ServerApplication former, HandoffPeerRequest request, string key, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var old = request.Intent;
            var claim = new CatalogTransferCommand(CatalogTransferAction.Claim, old.Slot, 0, 0, old.Source, old.Target, old.Epoch + 2);
            var planned = await metadata.Committer.CommitCatalogAsync(Command(request.Cluster, claim), token);
            var index = CatalogTransferLedger.Find(planned.Transfers, old.Slot)!.ClaimIndex;
            _ = await Assert.That(index).IsGreaterThan(old.AttemptIndex);
            var begin = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, old.Slot, index, 0);
            var pending = await metadata.Committer.CommitCatalogAsync(Command(request.Cluster, begin), token);
            _ = await Assert.That(CatalogTransferLedger.Find(pending.Transfers, old.Slot)!.Batch).IsNotNull();
            var current = await FindLeaderAsync(hosts, old.Source.ToString("N"), null, token);
            await WaitForCatalogAsync(current, pending.Revision, token);
            await RefuseOldFreezeAsync(current, former, request, token);
            using var channel = CreateBinaryChannel(current.Address);
            var client = new CacheWireClient(channel);
            var read = new GetValueAsyncRequest { CacheName = "default", Key = key };
            _ = await Assert.That((await client.GetValueAsync(read, cancellationToken: token)).Found).IsFalse();
            const string updated = "after-replay";
            var write = CreateWrite(key);
            write.Entry = new NodeCacheEntry<object?> { Value = updated, Version = 2 }.MapToWire();
            _ = await client.SetEntryAsync(write, cancellationToken: token);
            await VerifyValueAsync(current.Address, key, updated, token);
            var published = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            var owner = published.Slots!.Find(old.Slot);
            _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((old.Target, old.Epoch + 3));
            var target = await FindLeaderAsync(hosts, old.Target.ToString("N"), null, token);
            await WaitForCatalogAsync(target, published.Revision, token);
            await VerifyValueAsync(target.Address, key, updated, token);
        }

        private static async Task RefuseOldFreezeAsync(Authority current, ServerApplication former, HandoffPeerRequest request, CancellationToken token)
        {
            var receiver = current.App.Services.Require<CatalogHostState>();
            var remote = receiver.LocalNodeId;
            var pool = former.Services.Require<IServerClientPool>();
            using var lease = pool.LeaseChannel(remote, token);
            var pending = lease.Client.SendAsync(PeerOperation.SlotHandoff, request, HandoffPeerReceipt.Parser, lease.Token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            var sender = former.Services.Require<CatalogHostState>().LocalNodeId;
            var expected = receiver.IsMetadataVoter(sender) ? FrameStatus.Unavailable : FrameStatus.PermissionDenied;
            _ = await Assert.That(error.StatusCode).IsEqualTo(expected);
            _ = await Assert.That(await current.App.Services.Require<IHandoffPeerHandler>().ExecuteAsync("n1", request, token)).IsNull();
            var owner = receiver.Current!.Slots!.Find(request.Intent.Slot);
            _ = await Assert.That((owner.GroupId, owner.Epoch)).IsEqualTo((request.Intent.Source, request.Intent.Epoch + 2));
        }
    }
}
