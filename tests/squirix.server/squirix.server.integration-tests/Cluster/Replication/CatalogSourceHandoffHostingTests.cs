using System;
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
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercise expiry through a range fence, elections and recovery.</summary>
public sealed partial class CatalogSourceHandoffHostingTests : NodeIntegrationTestBase
{
    internal static async Task VerifyRefusedAsync(CacheWireClient client, string key, CancellationToken token, UpdateAsyncRequest? compare = null)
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

    private static Guid OtherGroup(CatalogGroupDirectory groups, Guid source)
    {
        foreach (var placement in groups.Placements)
        {
            if (placement.Plan.GroupId != source && placement.Proof != null)
                return placement.Plan.GroupId;
        }

        throw new InvalidOperationException("The catalog did not publish a second ready group.");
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
                var record = RangeMutationCodec.Read(frame.Payload, new(frame.LogIndex, frame.Term), out _);
                _ = await Assert.That((record.OperationId, record.OperationScope, record.CacheName))
                    .IsEqualTo((tombstone, ReplicaExpirationOperationId.OperationScope, Cache));
                _ = await Assert.That(record.MutationKind).IsEqualTo(ReplicaMutationKinds.Expire);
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

    private sealed class AdjustableClock : TimeProvider
    {
        private long _offsetTicks;

        public override DateTimeOffset GetUtcNow() => System.GetUtcNow().AddTicks(Volatile.Read(ref _offsetTicks));

        internal void SetOffset(TimeSpan offset) => Volatile.Write(ref _offsetTicks, offset.Ticks);
    }
}
