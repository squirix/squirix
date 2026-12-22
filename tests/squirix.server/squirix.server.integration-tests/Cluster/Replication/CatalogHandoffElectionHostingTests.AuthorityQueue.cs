using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(40_000)]
    public Task QueuedBatchRechecksEveryAuthority(bool demote, CancellationToken token) =>
        RunHandoffAsync(default, token, probe: (hosts, _, stopping) => CursorHandoff.QueueBehindFreezeAsync(hosts, demote, stopping));

    private static partial class CursorHandoff
    {
        internal static async Task QueueBehindFreezeAsync((ServerApplication App, Uri Address)[] nodes, bool demote, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var parent = view.Ranges!.Routes[0];
            var source = await FindLeaderAsync(nodes, parent.Owner.ToString("N"), null, token);
            var leader = source.Committer;
            await WaitForCatalogAsync(source, view.Revision, token);
            var keys = CursorKeys.For(parent);
            const string cache = CursorWire.Cache;
            await leader.CommitSetAsync(RpcOperationIdentity.New(), cache, keys.Prefix, Value("moving"), token);
            await leader.CommitSetAsync(RpcOperationIdentity.New(), cache, keys.NativeTail, Value("before"), token);
            var bound = HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(keys.Prefix));
            var intent = await ReserveRangeAsync(metadata, parent, Other(view.Groups!, parent.Owner), Guid.NewGuid(), null, bound, token);
            var pending = catalog.Current!;
            await WaitForCatalogAsync(source, pending.Revision, token);
            var reads = new ReplicatedCache(leader.Local, source.App.Services.Require<ReplicaGroupCommitters>(), true);
            var held = await reads.FenceReadAsync(cache, keys.Prefix, token);
            if (!leader.Registry.TryGetLog(leader.GroupId, out var log))
                throw new InvalidOperationException("Missing source log.");
            var before = (await log.GetStatusAsync(token)).LastLogIndex;
            var request = RangeHandoffProgress.ParticipantStep(pending, intent, null, null);
            Task<RangeTransferRecord> freeze;
            Task revoke;
            Task atomic;
            Task moving;
            Task stable;
            // The control and user paths take the same FIFO catch-up gate before the commit gate.
            using (await leader.CatchUpGate.LockAsync(token))
            {
                freeze = leader.CommitRangeTransferAsync(request, token, source.Term);
                await leader.CatchUpGate.WaitUntilAsync(static gate => gate.HasWaiters, token);
                revoke = demote ? RevokeAsync() : Task.CompletedTask;
                atomic = DeleteBothAsync();
                moving = leader.CommitSetAsync(RpcOperationIdentity.New(), cache, keys.Prefix, Value("wrong"), token);
                stable = leader.CommitSetAsync(RpcOperationIdentity.New(), cache, keys.NativeTail, Value("after"), token);
                _ = await Assert.That(atomic.IsCompleted || moving.IsCompleted || stable.IsCompleted || freeze.IsCompleted).IsFalse();
            }

            var fence = await freeze;
            _ = await Assert.That(fence.Step).IsEqualTo(RangeTransferStep.Freeze);
            _ = await Assert.That(fence.Position.Index).IsEqualTo(before + 1);
            await revoke;
            await RefusedAsync(atomic, token);
            await RefusedAsync(moving, token);
            if (demote)
                await RefusedAsync(stable, token);
            else
                await stable.WaitAsync(token);

            _ = await Assert.That((await log.GetStatusAsync(token)).LastLogIndex).IsEqualTo(fence.Position.Index + (demote ? 0UL : 1UL));
            var left = await leader.Local.GetEntryAsync(new CacheKey(cache, keys.Prefix), token);
            var right = await leader.Local.GetEntryAsync(new CacheKey(cache, keys.NativeTail), token);
            _ = await Assert.That(StoredValueProbe.Text(left?.Value)).IsEqualTo("moving");
            _ = await Assert.That(StoredValueProbe.Text(right?.Value)).IsEqualTo(demote ? "before" : "after");
            if (!demote)
            {
                var abort = new RangeCatalogCommand(RangeCatalogAction.Abort, pending.Revision, Proof(pending, intent).Change);
                var result = await metadata.Committer.CommitCatalogAsync(new CatalogLogCommand(CatalogLogCommand.RangeVersion,
                    pending.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: abort), token);
                _ = await Assert.That(Proof(result, intent).Aborted).IsTrue();
                await AdvanceToAsync(metadata, intent, CursorCut.Released, token, expectAbort: true);
                await WaitForCatalogAsync(source, catalog.Current!.Revision, token);
                var fresh = await reads.GetEntryAsync(new CacheKey(cache, keys.Prefix), token);
                _ = await Assert.That(StoredValueProbe.Text(fresh?.Value)).IsEqualTo("moving");
            }

            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(held.GetEntryAsync(token).AsTask(),
                TimeSpan.FromSeconds(3), TimeProvider.System, token);
            _ = await Assert.That((failure.StatusCode, failure.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ReadQuorumUnconfirmedDetail));

            async Task RevokeAsync()
            {
                using var gate = await leader.CatchUpGate.LockAsync(token);
                _ = await Assert.That(leader.Applier.RangePrefix!.HasSourceFence(cache, keys.Prefix)).IsTrue();
                leader.Election!.Voting.YieldLeadership(source.Term);
            }

            Task<int> DeleteBothAsync()
            {
                var id = RpcOperationIdentity.New();
                var canonical = ReplicaAtomicRemove.ValidateKeys([keys.NativeTail, keys.Prefix]);
                var encoded = ReplicaAtomicRemove.EncodeKeys(canonical);
                var fingerprint = ReplicaOperationFingerprints.RemoveMany(id, cache, canonical, encoded);
                var command = new ReplicaAtomicRemove.Request(id, cache, canonical, encoded, fingerprint,
                    source.App.Services.Require<INodeLocator>());
                return leader.CommitAsync(new ReplicaStateCommitRequest<ReplicaAtomicRemove.Request>(
                    (cache, id, canonical[0]), command, static change => change.Fingerprint,
                    static (factory, change, index, stopping) => factory.AtomicRemovals.PrepareAsync(change, index, stopping))
                {
                    CommitAlone = true,
                }, ReplicaAtomicRemove.DecodeRemoved, token);
            }
        }

        internal static NodeCacheEntry<StoredValue> Value(string text) => new(StoredValue.FromText(text), 1, null);

        internal static async Task RefusedAsync(Task task, CancellationToken token)
        {
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(task, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue();
        }
    }
}
