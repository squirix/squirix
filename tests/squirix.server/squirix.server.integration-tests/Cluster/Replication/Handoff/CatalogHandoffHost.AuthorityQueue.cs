using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Support.NodeIntegrationTestBase;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static partial class CursorHandoff
    {
        internal static async Task QueueBehindFreezeAsync((ServerApplication App, Uri Address)[] nodes, bool demote, CancellationToken token, CursorHosts? recovery = null)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await CatalogElectionDiagnostics.WaitForInitialRangesAsync(nodes, catalog, token);
            var view = catalog.Current!;
            var parent = view.Ranges!.Routes[0];
            var source = await FindLeaderAsync(nodes, parent.Owner.ToString("N"), null, token);
            var leader = source.Committer;
            await WaitForCatalogAsync(source, view.Revision, token);
            var keys = CursorKeys.For(in parent);
            const string cache = CursorWire.Cache;
            var reads = new ReplicatedCache(leader.Local, source.App.Services.Require<ReplicaGroupCommitters>(), true);
            await VerifyInsertAfterReadIndexAsync(leader, reads, keys.Prefix, keys.NativeTail, token);
            await leader.CommitSetAsync(RpcOperationIdentity.New(), cache, keys.NativeTail, Value("before"), token);
            var bound = HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(keys.Prefix));
            var history = new AtomicRemoveHistory();
            var plan = Guid.NewGuid();
            var intent = await ReserveRangeAsync(metadata, parent, Other(view.Groups!, parent.Owner), plan, null, bound, token);
            var pending = catalog.Current!;
            await WaitForCatalogAsync(source, pending.Revision, token);
            var held = await reads.FenceReadAsync(cache, keys.Prefix, token);
            var crossing = demote ? default : await reads.FenceReadAsync(cache, keys.Prefix, token);
            if (!leader.Registry.TryGetLog(leader.GroupId, out var log))
                throw new InvalidOperationException("Missing source log.");
            var before = (await log.GetStatusAsync(token)).LastLogIndex;
            var fence = await VerifyQueueAsync(source, keys, (pending, intent), (history, before), demote, token);

            _ = await Assert.That((await log.GetStatusAsync(token)).LastLogIndex).IsEqualTo(fence.Position.Index + (demote ? 0UL : 1UL));
            var left = await leader.Local.GetEntryAsync(new CacheKey(cache, keys.Prefix), token);
            var right = await leader.Local.GetEntryAsync(new CacheKey(cache, keys.NativeTail), token);
            _ = await Assert.That(StoredValueProbe.Text(left?.Value)).IsEqualTo("moving");
            _ = await Assert.That(StoredValueProbe.Text(right?.Value)).IsEqualTo(demote ? "before" : "after");
            if (!demote)
            {
                // This lookup confirmed its read index before the freeze was applied.
                var frozen = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                    crossing.GetValueWithDeadlineAsync(token).AsTask(),
                    TimeSpan.FromSeconds(3),
                    TimeProvider.System,
                    token);
                _ = await Assert.That((frozen.StatusCode, frozen.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.SlotTransferInProgressDetail));
                await VerifyAbortAsync((metadata, source), (pending, intent), catalog, reads, keys, token);
            }

            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                held.GetEntryAsync(token).AsTask(),
                TimeSpan.FromSeconds(3),
                TimeProvider.System,
                token);
            _ = await Assert.That((failure.StatusCode, failure.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ReadQuorumUnconfirmedDetail));

            if (recovery != null)
                await VerifyRecoveryAsync(nodes, recovery, source, (view, pending.Revision, intent), (plan, bound, keys), history, token);
        }

        internal static NodeCacheEntry<StoredValue> Value(string text) => new(StoredValue.FromText(text), 1);

        internal static async Task RefusedAsync(Task task, CancellationToken token)
        {
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(task, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue();
        }

        private static async Task VerifyInsertAfterReadIndexAsync(
            ReplicaGroupCommitter leader, ReplicatedCache reads, string key, string neighbor, CancellationToken token)
        {
            const string cache = CursorWire.Cache;
            var beforeInsert = await reads.FenceReadAsync(cache, key, token);
            var beforeNeighbor = await reads.FenceReadAsync(cache, neighbor, token);
            await leader.CommitSetAsync(RpcOperationIdentity.New(), cache, key, Value("moving"), token);
            _ = await Assert.That(StoredValueProbe.Text((await beforeInsert.GetEntryAsync(token))?.Value)).IsEqualTo("moving");
            _ = await Assert.That((await beforeNeighbor.GetValueWithDeadlineAsync(token)).Found).IsFalse();
        }

        private static async Task<RangeTransferRecord> VerifyQueueAsync(
            Authority source,
            CursorKeys keys,
            (CatalogCheckpoint Pending, RangeTransferIdentity Intent) move,
            (AtomicRemoveHistory History, ulong Before) state,
            bool demote,
            CancellationToken token)
        {
            const string cache = CursorWire.Cache;
            var leader = source.Committer;
            var (history, before) = state;
            var request = RangeHandoffProgress.ParticipantStep(move.Pending, move.Intent, null, null);
            Task<RangeTransferRecord> freeze;
            Task revoke;
            int queued;
            Task atomic;
            Task moving;
            Task stable;

            // The control and user paths take the same FIFO catch-up gate before the commit gate.
            using (await leader.CatchUpGate.LockAsync(token))
            {
                freeze = leader.CommitRangeTransferAsync(request, token, source.Term);
                await leader.CatchUpGate.WaitUntilAsync(static gate => gate.HasWaiters, token);
                revoke = demote ? RevokeAsync() : Task.CompletedTask;
                queued = history.Begin();
                atomic = DeleteBothAsync(source, keys, token);
                moving = leader.CommitSetAsync(RpcOperationIdentity.New(), cache, keys.Prefix, Value("wrong"), token);
                stable = leader.CommitSetAsync(RpcOperationIdentity.New(), cache, keys.NativeTail, Value("after"), token);
                _ = await Assert.That(atomic.IsCompleted || moving.IsCompleted || stable.IsCompleted || freeze.IsCompleted).IsFalse();
            }

            var fence = await freeze;
            _ = await Assert.That(fence.Step).IsEqualTo(RangeTransferStep.Freeze);
            _ = await Assert.That(fence.Position.Index).IsEqualTo(before + 1);
            await revoke;
            await RefusedAsync(atomic, token);
            history.End(queued, AtomicRemoveHistory.Action.Rejected, 0);
            await RefusedAsync(moving, token);
            if (demote)
                await RefusedAsync(stable, token);
            else
                await stable.WaitAsync(token);

            return fence;

            async Task RevokeAsync()
            {
                using var gate = await leader.CatchUpGate.LockAsync(token);
                _ = await Assert.That(leader.Applier.RangePrefix!.HasSourceFence(cache, keys.Prefix)).IsTrue();
                leader.Election!.Voting.YieldLeadership(source.Term);
            }
        }

        private static Task<int> DeleteBothAsync(Authority source, CursorKeys keys, CancellationToken token)
        {
            const string cache = CursorWire.Cache;
            var leader = source.Committer;
            var id = RpcOperationIdentity.New();
            var canonical = ReplicaAtomicRemove.ValidateKeys([keys.NativeTail, keys.Prefix]);
            var encoded = ReplicaAtomicRemove.EncodeKeys(canonical);
            var fingerprint = ReplicaOperationFingerprints.RemoveMany(id, cache, canonical, encoded);
            var command = new ReplicaAtomicRemove.Request(
                id,
                cache,
                canonical,
                encoded,
                fingerprint,
                source.App.Services.Require<INodeLocator>());
            return leader.CommitAsync(
                new ReplicaStateCommitRequest<ReplicaAtomicRemove.Request>(
                (cache, id, canonical[0]),
                command,
                static change => change.Fingerprint,
                static (factory, change, index, stopping) => factory.AtomicRemovals.PrepareAsync(change, index, stopping))
                {
                    CommitAlone = true,
                },
                ReplicaAtomicRemove.DecodeRemoved,
                token);
        }

        private static async Task VerifyAbortAsync(
            (Authority Metadata, Authority Source) pair,
            (CatalogCheckpoint Pending, RangeTransferIdentity Intent) move,
            CatalogHostState catalog,
            ReplicatedCache reads,
            CursorKeys keys,
            CancellationToken token)
        {
            var (metadata, source) = pair;
            var (pending, intent) = move;
            var abort = new RangeCatalogCommand(RangeCatalogAction.Abort, pending.Revision, Proof(pending, intent).Change);
            var result = await metadata.Committer.CommitCatalogAsync(
                new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                pending.ClusterId,
                0,
                0,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: abort),
                token);
            _ = await Assert.That(Proof(result, intent).Aborted).IsTrue();
            await AdvanceToAsync(metadata, intent, CursorCut.Released, token, true);
            await WaitForCatalogAsync(source, catalog.Current!.Revision, token);
            var fresh = await reads.GetEntryAsync(new CacheKey(CursorWire.Cache, keys.Prefix), token);
            _ = await Assert.That(StoredValueProbe.Text(fresh?.Value)).IsEqualTo("moving");
        }

        private static async Task VerifyRecoveryAsync(
            (ServerApplication App, Uri Address)[] nodes,
            CursorHosts recovery,
            Authority source,
            (CatalogCheckpoint View, ulong Revision, RangeTransferIdentity Intent) move,
            (Guid Plan, HandoffBoundary Bound, CursorKeys Keys) range,
            AtomicRemoveHistory history,
            CancellationToken token)
        {
            const string cache = CursorWire.Cache;
            var (plan, bound, keys) = range;
            var (view, revisionAtFreeze, intent) = move;
            var parent = intent.Parent;
            var leader = source.Committer;
            await source.App.DisposeAsync();
            var successor = await FindLeaderAsync(nodes, leader.GroupId, source.App, token, TimeSpan.FromSeconds(35));
            _ = await Assert.That(successor.Term).IsGreaterThan(source.Term);
            await recovery.RestartAsync(source.Address, token);
            var current = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(current, revisionAtFreeze, token);
            await AdvanceToAsync(current, intent, CursorCut.Released, token);
            var revision = current.App.Services.Require<CatalogHostState>().Current!.Revision;
            var groups = (leader.GroupId, Other(view.Groups!, parent.Owner).ToString("N"));
            var pair = await CreateRace.FindAsync(nodes, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, revision, token);
            await using var target = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(pair.Target.App), token);
            var rejected = history.Begin();
            _ = await Assert.That(await target.SendAsync(token, "DEL", keys.Prefix, keys.NativeTail)).StartsWith("-TRYAGAIN ", StringComparison.Ordinal);
            history.End(rejected, AtomicRemoveHistory.Action.Rejected, 0);
            await ReadTextAsync(pair.Target, keys.Prefix, intent.Attempt, "moving");
            await ReadTextAsync(pair.Source, keys.NativeTail, Guid.Empty, "before");
            await Console.Out.WriteLineAsync($"atomic-fence term={source.Term}->{successor.Term} attempt={intent.Attempt} revision={revision} effects=0".AsMemory(), token);

            var tail = await ReserveRangeAsync(current, parent, intent.Target, plan, bound, null, token);
            var reunited = await TransferRunner.ResumeRangeAsync(nodes, null, tail, current.App.Services.Require<CatalogHostState>().Current!.Revision, keys.NativeTail, token);
            await ReadTextAsync(reunited, keys.Prefix, Guid.Empty, "moving");
            await ReadTextAsync(reunited, keys.NativeTail, Guid.Empty, "before");
            await AtomicRetry.LoseAtomicReplyAsync(nodes, reunited, (keys.Prefix, keys.NativeTail), history, token);
            return;

            async Task ReadTextAsync(Authority owner, string key, Guid attempt, string expected)
            {
                using var channel = CreateBinaryChannel(owner.Address);
                var hint = Route(owner, key);
                _ = await Assert.That(hint.Range!.Attempt).IsEqualTo(attempt);
                var get = new GetValueAsyncRequest { CacheName = cache, Key = key };
                var start = history.Begin();
                var result = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
                _ = await Assert.That(result.Found).IsTrue();
                _ = await Assert.That(result.Value!.StringValue).IsEqualTo(expected);
                var first = string.Equals(key, keys.Prefix, StringComparison.Ordinal);
                history.End(start, first ? AtomicRemoveHistory.Action.ReadFirst : AtomicRemoveHistory.Action.ReadSecond, first ? 1 : 2);
            }
        }
    }
}
