using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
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
    private enum Scenario
    {
        Displace = 0,
        Apply = 1,
        Promote = 2,
    }

    /// <summary>Replaces an uncommitted source index in a new term, then moves the slot without acknowledging the displaced operation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(170_000)]
    public Task QueuedWriteCannotAcknowledgeReusedIndex(CancellationToken token) => QueuedWrite.VerifyAsync(Scenario.Displace, token);

    /// <summary>Exports a committed mutation only after the source has applied it and frozen the interval.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(170_000)]
    public Task FreezeWaitsForCommittedWriteApply(CancellationToken token) => QueuedWrite.VerifyAsync(Scenario.Apply, token);

    /// <summary>Refuses capture until the elected source applies the acknowledged write and its committed fence.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(170_000)]
    public Task ElectedSourceWaitsForAppliedFreeze(CancellationToken token) => QueuedWrite.VerifyAsync(Scenario.Promote, token);

    private static class QueuedWrite
    {
        private const string Tag = "{queued-source-write}";
        private const string Original = "original" + Tag;
        private const string Displaced = "displaced" + Tag;
        private const string Cache = "default";

        internal static async Task VerifyAsync(Scenario scenario, CancellationToken token)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("catalog-queued-source");
            var manifest = new GenesisManifest(1, Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
            var path = Path.Join(directory, "genesis.json");
            var network = new ReplicaNetworkFaults();
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                await using var a = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(directory, "a"), token, configuration: (null, null, null, network.Bind("n1")));
                await using var b = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(directory, "b"), token, configuration: (null, null, null, network.Bind("n2")));
                await using var c = await StartVoterAsync(owned, (nodes[2], peers), path, Path.Join(directory, "c"), token, configuration: (null, null, null, network.Bind("n3")));
                (ServerApplication App, Uri Address)[] hosts = [(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)];
                if (scenario != Scenario.Displace)
                    await ExerciseApplyAsync(hosts, scenario == Scenario.Promote ? network : null, token);
                else
                    await ExerciseQueueAsync(hosts, network, token);
            }
            finally
            {
                foreach (var node in nodes)
                    ListenPortPool.IntegrationTests.ReleasePort(node.Uri.Port);
                foreach (var voter in manifest.Voters)
                    ListenPortPool.IntegrationTests.ReleasePort(voter.RespAddress.Port);
            }
        }

        private static async Task ExerciseApplyAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults? network, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Slots != null, token);
            var view = catalog.Current!;
            var slot = RedisHashSlot.GetSlot(Displaced);
            var owner = view.Slots!.Find(slot);
            var target = Other(view.Groups!, owner.GroupId);
            var groups = (Source: owner.GroupId.ToString("N"), Target: target.ToString("N"));
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            var claim = new CatalogTransferCommand(CatalogTransferAction.Claim, slot, 0, 0, owner.GroupId, target, owner.Epoch);
            var planned = (await metadata.Committer.CommitCatalogAsync(Command(view.ClusterId, claim), token)).Transfers[0];
            var begin = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, slot, planned.ClaimIndex, 0);
            var pending = await metadata.Committer.CommitCatalogAsync(Command(view.ClusterId, begin), token);
            var intent = new HandoffInterval(slot, owner.GroupId, target, owner.Epoch, planned.ClaimIndex, pending.Transfers[0].Batch!.AttemptIndex, null, null);
            var source = await FindLeaderAsync(hosts, groups.Source, null, token);
            await WaitForCatalogAsync(source, pending.Revision, token);
            if (network == null)
                await VerifyApplyBarrierAsync(source, (view.ClusterId, intent, owner.Epoch), token);
            else
                await VerifyLaggingPromotionAsync(hosts, network, source, (view.ClusterId, intent, pending.Revision), token);

            var finished = await AdvanceAsync(metadata, CatalogTransferAction.ObserveActivation, token);
            var moved = finished.Slots!.Find(slot);
            _ = await Assert.That((moved.GroupId, moved.Epoch)).IsEqualTo((target, owner.Epoch + 1));
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, finished.Revision, token);
            await VerifyValueAsync(pair.Target.Address, Displaced, "committed-before-freeze", token);
        }

        private static async Task VerifyLaggingPromotionAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ReplicaNetworkFaults network,
            Authority source,
            (Guid Cluster, HandoffInterval Intent, ulong Revision) move,
            CancellationToken token)
        {
            var group = source.Committer.GroupId;
            var replicas = Array.FindAll(hosts, host => host.App != source.App);
            var candidate = replicas[0].App;
            var catalog = candidate.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(state => state.Current?.Revision >= move.Revision, token);
            _ = await Assert.That(candidate.Services.Require<ReplicaGroupRegistry>().TryGetLog(group, out var first)).IsTrue();
            _ = await Assert.That(replicas[1].App.Services.Require<ReplicaGroupRegistry>().TryGetLog(group, out var second)).IsTrue();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var barrier = candidate.Services.Require<IJournalCoordinator>().ExecuteUnderSnapshotBarrierAsync(
                (Entered: entered, Release: release),
                static (gate, _, stopping) =>
                {
                    gate.Entered.SetResult();
                    return new ValueTask(gate.Release.Task.WaitAsync(stopping));
                },
                token).AsTask();
            var id = catalog.LocalNodeId;
            var handler = candidate.Services.Require<IHandoffPeerHandler>();
            try
            {
                await entered.Task.WaitAsync(token);
                var (operation, fence) = await WriteAndFreezeAsync(source, move.Cluster, move.Intent, token);
                var capture = new HandoffPeerRequest { Cluster = move.Cluster, Intent = move.Intent, Step = HandoffPeerStep.Capture, Freeze = fence };
                await (Log: first!, fence.Index).WaitUntilValueAsync(
                    static async (state, stopping) => (await state.Log.GetStatusAsync(stopping)).EffectiveCommitIndex >= state.Index,
                    token);
                var entries = (await first!.ReadEntriesAsync(fence.Index - 1, 1, token)).Entries;
                _ = await Assert.That(entries.Count).IsEqualTo(1);
                _ = await Assert.That(ReplicaLogCodec.DecodeBorrowed(entries[0].Payload)?.OperationId).IsEqualTo(operation);
                network.AdmitOnlyCandidate(group, id);
                using var partition = network.HoldAppend(source.App.Services.Require<CatalogHostState>().LocalNodeId, group, RpcOperationIdentity.New());
                partition.Isolate();
                await WaitForVotesAsync(first, second!, id, source.Term, token);
                _ = await Assert.That((await first.GetStatusAsync(token)).LastAppliedIndex).IsLessThan(entries[0].LogIndex);
                _ = await Assert.That(await handler.ExecuteAsync(id, capture, token)).IsNull();
                _ = release.TrySetResult();
                var promoted = await FindLeaderAsync(hosts, group, source.App, token);
                _ = await Assert.That(promoted.Address).IsEqualTo(replicas[0].Address);
                _ = await Assert.That(promoted.Committer.Applier.AppliedIndex).IsGreaterThanOrEqualTo(fence.Index);
                var exported = await handler.ExecuteAsync(id, capture, token);
                _ = await Assert.That(exported?.Ready).IsNotNull();
            }
            finally
            {
                network.RestoreCandidates();
                _ = release.TrySetResult();
                await barrier;
            }
        }

        private static async Task<(string Operation, HandoffLogPosition Fence)> WriteAndFreezeAsync(
            Authority source, Guid cluster, HandoffInterval intent, CancellationToken token)
        {
            var id = source.App.Services.Require<CatalogHostState>().LocalNodeId;
            var operation = RpcOperationIdentity.New();
            var added = await SendCreateAsync(source, intent.Epoch, operation, "committed-before-freeze", token);
            _ = await Assert.That(added.Added).IsTrue();
            await VerifyValueAsync(source.Address, Displaced, "committed-before-freeze", token);
            var request = new HandoffPeerRequest { Cluster = cluster, Intent = intent, Step = HandoffPeerStep.Freeze };
            var receipt = await source.App.Services.Require<IHandoffPeerHandler>().ExecuteAsync(id, request, token);
            _ = await Assert.That(receipt?.Position).IsNotNull();
            var fence = receipt!.Position.GetValueOrDefault();
            return (operation, fence);
        }

        private static Task WaitForVotesAsync(IFollowerLog first, IFollowerLog second, string id, ulong term, CancellationToken token) =>
            (Candidate: first, Peer: second, id, Term: term).WaitUntilValueAsync(
                static async (state, stopping) =>
                {
                    var a = await state.Candidate.GetStatusAsync(stopping);
                    var b = await state.Peer.GetStatusAsync(stopping);
                    return a.CurrentTerm > state.Term && a.CurrentTerm == b.CurrentTerm && string.Equals(a.VotedFor, state.id, StringComparison.Ordinal) &&
                           string.Equals(b.VotedFor, state.id, StringComparison.Ordinal);
                },
                token);

        private static async Task VerifyApplyBarrierAsync(
            Authority source, (Guid Cluster, HandoffInterval Intent, ulong Epoch) move, CancellationToken token)
        {
            _ = await Assert.That(source.Committer.Registry.TryGetLog(source.Committer.GroupId, out var found)).IsTrue();
            var log = found!;
            var through = (await log.GetStatusAsync(token)).CommitIndex;
            var journal = source.App.Services.Require<IJournalCoordinator>();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var barrier = journal.ExecuteUnderSnapshotBarrierAsync(
                (Entered: entered, Release: release),
                static (gate, _, stopping) =>
                {
                    gate.Entered.SetResult();
                    return new ValueTask(gate.Release.Task.WaitAsync(stopping));
                },
                token).AsTask();
            var operation = RpcOperationIdentity.New();
            Task<TryAddAsyncResponse>? write = null;
            Task<HandoffPeerReceipt?>? freeze = null;
            ulong index;
            try
            {
                await entered.Task.WaitAsync(token);
                write = SendCreateAsync(source, move.Epoch, operation, "committed-before-freeze", token);
                await (Log: log, Through: through).WaitUntilValueAsync(
                    static async (state, stopping) => (await state.Log.GetStatusAsync(stopping)).CommitIndex > state.Through,
                    token);
                var committed = await log.GetCommittedEntriesAsync(through, 1, token);
                _ = await Assert.That(committed.Count).IsEqualTo(1);
                var entry = committed[0];
                index = entry.LogIndex;
                _ = await Assert.That(ReplicaLogCodec.DecodeBorrowed(entry.Payload)?.OperationId).IsEqualTo(operation);
                _ = await Assert.That(source.Committer.Applier.AppliedIndex).IsLessThan(index);
                _ = await Assert.That(write.IsCompleted).IsFalse();

                var handler = source.App.Services.Require<IHandoffPeerHandler>();
                var peer = source.App.Services.Require<CatalogHostState>().LocalNodeId;
                var request = new HandoffPeerRequest { Cluster = move.Cluster, Intent = move.Intent, Step = HandoffPeerStep.Freeze };
                freeze = handler.ExecuteAsync(peer, request, token);
                _ = await Assert.That(freeze.IsCompleted).IsFalse();
                _ = await Assert.That(source.Committer.Applier.SourceAuthority!.Read(move.Intent.Slot)?.Frozen).IsNull();
            }
            finally
            {
                _ = release.TrySetResult();
                await barrier;
            }

            _ = await Assert.That((await write).Added).IsTrue();
            var frozen = (await freeze)?.Position;
            _ = await Assert.That(frozen).IsNotNull();
            _ = await Assert.That(frozen.GetValueOrDefault().Index).IsGreaterThan(index);
        }

        private static async Task ExerciseQueueAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Slots != null, token);
            var view = catalog.Current!;
            var slot = RedisHashSlot.GetSlot(Original);
            var owner = view.Slots!.Find(slot);
            var target = Other(view.Groups!, owner.GroupId);
            var sourceGroup = owner.GroupId.ToString("N");
            var source = await FindLeaderAsync(hosts, sourceGroup, null, token);
            using (var baseline = CreateBinaryChannel(source.Address))
                await VerifyWriteAsync(new CacheWireClient(baseline), Original, token);

            var operation = RpcOperationIdentity.New();
            var nodeId = source.App.Services.Require<CatalogHostState>().LocalNodeId;
            using var held = network.HoldAppend(nodeId, sourceGroup, operation);
            var request = SendCreateAsync(source, owner.Epoch, operation, "forbidden-old-write", token);
            try
            {
                var abandoned = await held.WaitForEntryAsync(token);
                _ = await Assert.That(request.IsCompleted).IsFalse();
                _ = await Assert.That(abandoned.Term).IsEqualTo(source.Term);
                await VerifyUncommittedAsync(source, abandoned.LogIndex, token);
                var replacement = held.TrackReplacement(abandoned.LogIndex, abandoned.Term);
                held.Isolate();
                var elected = await FindLeaderAsync(hosts, sourceGroup, source.App, token);
                await VerifyReplacementAsync(elected, abandoned, operation, token);

                var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
                var frozen = await StartAsync(metadata, (slot, owner, target), null, token);
                var groups = (sourceGroup, target.ToString("N"));
                var pending = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.WaitForViewsAsync(pending, frozen.Revision, token);
                await CreateRace.VerifyAsync(pending, ("after-reused-index-freeze", owner.Epoch, owner.Epoch), (null, null), Tag, token);

                // An uncommitted position cannot be replaced behind a committed freeze in the same Raft log.
                // Change terms again with the fence committed while the displaced append is still in flight.
                await ElectAfterFreezeAsync(hosts, network, source, elected, slot, token);
                await DeliverReplacementAsync(held, replacement, (elected.Term, abandoned.LogIndex), request, token);
                var activeSource = await FindLeaderAsync(hosts, sourceGroup, source.App, token);
                await VerifyEffectCountAsync(activeSource, operation, token);
                await VerifyActivationAsync((metadata, hosts), (slot, groups, owner.Epoch, source), token);
            }
            finally
            {
                held.Dispose();
                Task pending = request;
                await pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        private static async Task DeliverReplacementAsync(
            ReplicaNetworkFaults.HeldAppend held, ReplicaNetworkFaults.ReusedPosition replacement, (ulong Term, ulong Index) expected, Task request, CancellationToken token)
        {
            var success = await replacement.Reply.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That((success.Success, success.CurrentTerm, success.LastLogIndex)).IsEqualTo((true, expected.Term, expected.Index));
            _ = await Assert.That(replacement.Delivered.Task.IsCompleted).IsFalse();
            var pendingAtRelease = !request.IsCompleted;
            if (!pendingAtRelease)
                await VerifyRejectedAsync(request, token);

            held.ReturnReplacement(in success);
            await replacement.Delivered.Task.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
            var pendingAtDelivery = !request.IsCompleted;
            _ = await Assert.That(request.IsCompletedSuccessfully).IsFalse();
            held.Heal();
            if (pendingAtRelease)
                await VerifyRejectedAsync(request, token);

            await Console.Out.WriteLineAsync($"Replacement term={success.CurrentTerm} index={success.LastLogIndex} pendingAtRelease={pendingAtRelease} pendingAtDelivery={pendingAtDelivery} refused=true".AsMemory(), token);
        }

        private static async Task ElectAfterFreezeAsync(
            (ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, Authority isolated, Authority incumbent, int slot, CancellationToken token)
        {
            var survivor = Array.Find(hosts, host => host.App != isolated.App && host.App != incumbent.App);
            var group = incumbent.Committer.GroupId;
            var previous = incumbent.Committer.Applier.SourceAuthority!.Read(slot)?.Frozen;
            _ = await Assert.That(previous).IsNotNull();
            network.AdmitOnlyCandidate(group, survivor.App.Services.Require<CatalogHostState>().LocalNodeId);
            try
            {
                incumbent.Committer.Election!.Voting.YieldLeadership(incumbent.Term);
                var next = await FindLeaderAsync([survivor], group, null, token, TimeSpan.FromSeconds(25));
                _ = await Assert.That(next.Term).IsGreaterThan(incumbent.Term);
                var frozen = next.Committer.Applier.SourceAuthority!.Read(slot)?.Frozen;
                _ = await Assert.That(frozen?.Position).IsEqualTo(previous!.Position);
                _ = await Assert.That(frozen?.Intent).IsEqualTo(previous.Intent);
            }
            finally
            {
                network.RestoreCandidates();
            }
        }

        private static async Task VerifyEffectCountAsync(Authority owner, string abandoned, CancellationToken token)
        {
            _ = await Assert.That(owner.Committer.Registry.TryGetLog(owner.Committer.GroupId, out var log)).IsTrue();
            var commit = (await log!.GetStatusAsync(token)).CommitIndex;
            var entries = await log.GetCommittedEntriesAsync(0, int.CreateChecked(commit), token);
            _ = await Assert.That(entries.Count).IsEqualTo(int.CreateChecked(commit));
            var applied = 0;
            foreach (var entry in entries)
            {
                if (ReplicaLogCodec.DecodeBorrowed(entry.Payload) is not { } record)
                    continue;

                _ = await Assert.That(record.OperationId).IsNotEqualTo(abandoned);
                if (!string.Equals(record.CacheName, Cache, StringComparison.Ordinal) || record.MutationPayload.IsEmpty)
                    continue;

                var key = Encoding.UTF8.GetString(record.KeyPayload.Span);
                _ = await Assert.That(key).IsNotEqualTo(Displaced);
                if (string.Equals(key, Original, StringComparison.Ordinal))
                    applied++;
            }

            _ = await Assert.That(applied).IsEqualTo(1);
        }

        private static async Task VerifyUncommittedAsync(Authority source, ulong index, CancellationToken token)
        {
            _ = await Assert.That(source.Committer.Registry.TryGetLog(source.Committer.GroupId, out var local)).IsTrue();
            await (Log: local!, index, source.Term).WaitUntilValueAsync(
                static async (state, stopping) => await state.Log.GetTermAtAsync(state.index, stopping) == state.Term,
                token);
            _ = await Assert.That((await local!.GetStatusAsync(token)).CommitIndex).IsLessThan(index);
        }

        private static async Task VerifyReplacementAsync(Authority elected, FollowerLogEntry abandoned, string operation, CancellationToken token)
        {
            _ = await Assert.That(elected.Term).IsGreaterThan(abandoned.Term);
            _ = await Assert.That(elected.Committer.Registry.TryGetLog(elected.Committer.GroupId, out var leader)).IsTrue();
            var committed = await leader!.GetCommittedEntriesAsync(abandoned.LogIndex - 1, 1, token);
            _ = await Assert.That(committed.Count).IsEqualTo(1);
            var recovered = committed[0];
            _ = await Assert.That((recovered.LogIndex, recovered.Term)).IsEqualTo((abandoned.LogIndex, elected.Term));
            var canonical = ReplicaLogCodec.DecodeBorrowed(recovered.Payload);
            _ = await Assert.That(canonical?.OperationId).IsNotEqualTo(operation);
            _ = await Assert.That(canonical?.MutationKind).IsEqualTo(ReplicaMutationKinds.LeaderNoop);
            await Console.Out.WriteLineAsync($"Source {elected.Committer.GroupId} replaced index {abandoned.LogIndex} from term {abandoned.Term} with term {recovered.Term}.".AsMemory(), token);
        }

        private static async Task VerifyActivationAsync(
            (Authority Metadata, (ServerApplication App, Uri Address)[] Hosts) state,
            (int Slot, (string Source, string Target) Groups, ulong Epoch, Authority Former) placement,
            CancellationToken token)
        {
            var active = await AdvanceAsync(state.Metadata, CatalogTransferAction.ObserveActivation, token);
            var owner = active.Slots!.Find(placement.Slot);
            _ = await Assert.That((owner.GroupId.ToString("N"), owner.Epoch)).IsEqualTo((placement.Groups.Target, placement.Epoch + 1));
            var pair = await CreateRace.FindAsync(state.Hosts, placement.Groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, active.Revision, token);
            await VerifyValueAsync(pair.Target.Address, Original, "catalog-ready", token);
            using var channel = CreateBinaryChannel(pair.Target.Address);
            var cache = new CacheWireClient(channel);
            var read = await cache.GetValueAsync(new GetValueAsyncRequest { CacheName = Cache, Key = Displaced }, cancellationToken: token);
            _ = await Assert.That(read.Found).IsFalse();
            await DynamicMinorityNativeProbe.VerifyAsync(
                placement.Former.Address, (placement.Groups.Source, placement.Epoch, placement.Former.Term), Cache, [Displaced], token);
            var created = await SendCreateAsync(pair.Target, owner.Epoch, RpcOperationIdentity.New(), "new-owner-write", token);
            _ = await Assert.That(created.Added).IsTrue();
            await VerifyValueAsync(pair.Target.Address, Displaced, "new-owner-write", token);
        }

        private static async Task<TryAddAsyncResponse> SendCreateAsync(
            Authority leader, ulong epoch, string operation, string value, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(leader.Address);
            var add = new TryAddEntryAsyncRequest
            {
                CacheName = Cache,
                Key = Displaced,
                OperationId = operation,
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = value } },
            };
            var direct = new ClusterDirectCall
            {
                Operation = BinaryOperation.TryAddEntry,
                Hint = new ClusterDirectHint(leader.Committer.GroupId, epoch, leader.Term),
                PayloadMessage = add,
            };
            return await channel.ExchangeAsync(BinaryOperation.ClusterCall, direct, TryAddAsyncResponse.Parser, null, token);
        }

        private static async Task VerifyRejectedAsync(Task abandoned, CancellationToken token)
        {
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(abandoned, TimeSpan.FromSeconds(20), TimeProvider.System, token);
            _ = await Assert.That(failure.StatusCode is FrameStatus.Aborted or FrameStatus.FailedPrecondition or FrameStatus.Unavailable or FrameStatus.DeadlineExceeded)
                .IsTrue().Because(failure.Message);
        }
    }
}
