using System;
using System.IO;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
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
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private enum Scenario
    {
        Displace = 0,
        Apply = 1,
        Promote = 2,
    }

    private static class QueuedWrite
    {
        private const string Cache = "default";
        private const string Displaced = "queued-source-write";

        internal static async Task VerifyAsync(Scenario scenario, CancellationToken token)
        {
            ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
            ClusterIdentity? identity = null;
            var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
            using var owned = identity!;
            using var directory = new TempDirectory("catalog-queued-source");
            var manifest = RangeHostingManifest.Create(Guid.NewGuid(), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
            var path = Path.Join(directory, "genesis.json");
            var network = new ReplicaNetworkFaults();
            try
            {
                await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
                await using var a = await VoterHost.StartManualHandoffAsync(owned, (nodes[0], peers), path, Path.Join(directory, "a"), token, network.Bind("n1"));
                await using var b = await VoterHost.StartManualHandoffAsync(owned, (nodes[1], peers), path, Path.Join(directory, "b"), token, network.Bind("n2"));
                await using var c = await VoterHost.StartManualHandoffAsync(owned, (nodes[2], peers), path, Path.Join(directory, "c"), token, network.Bind("n3"));
                (ServerApplication App, Uri Address)[] hosts = [(a, nodes[0].Uri), (b, nodes[1].Uri), (c, nodes[2].Uri)];
                if (scenario != Scenario.Displace)
                    await ExerciseApplyAsync(hosts, scenario == Scenario.Promote ? network : null, token);
                else
                    await ExerciseQueueAsync(hosts, network, token);
            }
            finally
            {
                CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
            }
        }

        private static async Task DeliverReplacementAsync(
            ReplicaNetworkFaults.HeldAppend held,
            ReplicaNetworkFaults.ReusedPosition replacement,
            (ulong Term, ulong Index) expected,
            Task request,
            CancellationToken token)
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

            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(
                $"Replacement term={success.CurrentTerm} index={success.LastLogIndex} pendingAtRelease={pendingAtRelease} pendingAtDelivery={pendingAtDelivery} refused=true"
                   .AsMemory(),
                token);
        }

        private static async Task ElectAfterFreezeAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ReplicaNetworkFaults network,
            Authority isolated,
            Authority incumbent,
            RangeTransferIdentity intent,
            CancellationToken token)
        {
            var survivor = Array.Find(hosts, host => host.App != isolated.App && host.App != incumbent.App);
            var group = incumbent.Committer.GroupId;
            var formerPrefix = await incumbent.Committer.Applier.WaitForStablePrefixAsync(token);
            var previous = formerPrefix.ForkReplay().Latest(intent.Attempt);
            _ = await Assert.That(previous?.Step).IsEqualTo(RangeTransferStep.Freeze);
            network.AdmitOnlyCandidate(group, survivor.App.Services.Require<CatalogHostState>().LocalNodeId);
            try
            {
                incumbent.Committer.Election!.Voting.YieldLeadership(incumbent.Term);
                var next = await FindLeaderAsync([survivor], group, null, token, TimeSpan.FromSeconds(25));
                _ = await Assert.That(next.Term).IsGreaterThan(incumbent.Term);
                var nextPrefix = await next.Committer.Applier.WaitForStablePrefixAsync(token, previous!.Position.Index);
                var frozen = nextPrefix.ForkReplay().Latest(intent.Attempt);
                _ = await Assert.That(frozen?.Step).IsEqualTo(RangeTransferStep.Freeze);
                _ = await Assert.That(frozen?.Position).IsEqualTo(previous.Position);
                _ = await Assert.That(frozen?.Identity).IsEqualTo(previous.Identity);
            }
            finally
            {
                network.RestoreCandidates();
            }
        }

        private static async Task ExerciseApplyAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults? network, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var owner = Resolve(view).Parent;
            var target = Other(view.Groups!, owner.Owner);
            var groups = (Source: owner.Owner.ToString("N"), Target: target.ToString("N"));
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(metadata, view.Revision, token);
            var intent = await CursorHandoff.ReserveRangeAsync(metadata, owner, target, Guid.NewGuid(), null, null, token);
            var pending = metadata.App.Services.Require<CatalogHostState>().Current!;
            var source = await FindLeaderAsync(hosts, groups.Source, null, token);
            await WaitForCatalogAsync(source, pending.Revision, token);
            if (network == null)
                await VerifyApplyBarrierAsync(source, intent, token);
            else
                await VerifyLaggingPromotionAsync(hosts, network, source, (intent, pending.Revision), token);

            await CursorHandoff.AdvanceToAsync(metadata, intent, CursorHandoff.CursorCut.Released, token);
            var finished = metadata.App.Services.Require<CatalogHostState>().Current!;
            var moved = Resolve(finished).Parent;
            _ = await Assert.That((moved.Owner, moved.Epoch)).IsEqualTo((target, owner.Epoch + 1));
            var pair = await CreateRace.FindAsync(hosts, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, finished.Revision, token);
            await VerifyValueAsync(pair.Target.Address, Displaced, "committed-before-freeze", token);
        }

        private static async Task ExerciseQueueAsync((ServerApplication App, Uri Address)[] hosts, ReplicaNetworkFaults network, CancellationToken token)
        {
            var catalog = hosts[0].App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var owner = Resolve(view).Parent;
            var original = KeyInRange(in owner, "original");
            var target = Other(view.Groups!, owner.Owner);
            var sourceGroup = owner.Owner.ToString("N");
            var source = await FindLeaderAsync(hosts, sourceGroup, null, token);
            await WaitForCatalogAsync(source, view.Revision, token);
            using (var baseline = CreateBinaryChannel(source.Address))
                await VerifyWriteAsync(new CacheWireClient(baseline), original, token);
            var priorRoute = Hint(source);

            var operation = RpcOperationIdentity.New();
            var nodeId = source.App.Services.Require<CatalogHostState>().LocalNodeId;
            using var held = network.HoldAppend(nodeId, sourceGroup, operation);
            var request = SendCreateAsync(source, priorRoute, operation, "forbidden-old-write", token);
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

                var (metadata, intent) = await FreezeReplacementAsync(hosts, view.Revision, owner, target, token);
                var groups = (sourceGroup, target.ToString("N"));
                var pending = await CreateRace.FindAsync(hosts, groups, null, token);
                await CreateRace.WaitForViewsAsync(pending, metadata.App.Services.Require<CatalogHostState>().Current!.Revision, token);
                await VerifyFrozenRaceAsync(pending, intent, token);

                // An uncommitted position cannot be replaced behind a committed freeze in the same Raft log.
                // Change terms again with the fence committed while the displaced append is still in flight.
                await ElectAfterFreezeAsync(hosts, network, source, elected, intent, token);
                await DeliverReplacementAsync(held, replacement, (elected.Term, abandoned.LogIndex), request, token);
                var activeSource = await FindLeaderAsync(hosts, sourceGroup, source.App, token);
                await VerifyEffectCountAsync(activeSource, operation, original, token);
                await VerifyActivationAsync((metadata, hosts), (intent, groups, source.Address, priorRoute, original), token);
            }
            finally
            {
                held.Dispose();
                Task pending = request;
                await pending.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            }
        }

        private static Task<RangePeerFrame?> FreezeAsync(Authority source, RangeTransferIdentity intent, CancellationToken token)
        {
            var services = source.App.Services;
            var catalog = services.Require<CatalogHostState>();
            var request = new RangePeerFrame
            {
                Action = RangePeerAction.Append,
                Group = intent.Parent.Owner,
                Identity = intent,
                Term = source.Term,
                Record = RangeHandoffProgress.ParticipantStep(catalog.Current!, intent, null, null),
            };
            var handler = services.Require<IRangeHandoffHandler>();
            return handler.ExecuteRangeAsync(catalog.LocalNodeId, request, token);
        }

        private static async Task<(Authority Metadata, RangeTransferIdentity Intent)> FreezeReplacementAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ulong revision,
            RangeRoute owner,
            Guid target,
            CancellationToken token)
        {
            var metadata = await FindLeaderAsync(hosts, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(metadata, revision, token);
            var intent = await CursorHandoff.ReserveRangeAsync(metadata, owner, target, Guid.NewGuid(), null, null, token);
            await CursorHandoff.AdvanceToAsync(metadata, intent, CursorHandoff.CursorCut.Frozen, token);
            return (metadata, intent);
        }

        private static ClusterDirectHint Hint(Authority leader)
        {
            var state = leader.App.Services.Require<CatalogHostState>().Current!;
            var route = Resolve(state);
            return !string.Equals(route.Placement.StorageId, leader.Committer.GroupId, StringComparison.Ordinal)
                ? throw new InvalidOperationException("The queued write must address the current group.")
                : route.Hint(state.ClusterId, leader.Term);
        }

        private static Task HoldSnapshotAsync(ServerApplication candidate, TaskCompletionSource entered, TaskCompletionSource release, CancellationToken token) => candidate
           .Services.Require<IJournalCoordinator>().ExecuteUnderSnapshotBarrierAsync(
                (Entered: entered, Release: release),
                static (gate, _, stopping) =>
                {
                    gate.Entered.SetResult();
                    return new ValueTask(gate.Release.Task.WaitAsync(stopping));
                },
                token).AsTask();

        private static NativeRangeAuthority Resolve(CatalogCheckpoint state) =>
            NativeRangeAuthority.TryResolve(state, Cache, Displaced, out var owner) && owner.Attempt == Guid.Empty
                ? owner
                : throw new InvalidOperationException("No stable range owner for the queued write.");

        private static async Task<TryAddAsyncResponse> SendCreateAsync(Authority leader, ClusterDirectHint hint, string operation, string value, CancellationToken token)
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
                Hint = hint,
                PayloadMessage = add,
            };
            return await channel.ExchangeAsync(BinaryOperation.ClusterCall, direct, TryAddAsyncResponse.Parser, null, token);
        }

        private static async Task VerifyActivationAsync(
            (Authority Metadata, (ServerApplication App, Uri Address)[] Hosts) state,
            (RangeTransferIdentity Intent, (string Source, string Target) Groups, Uri Former, ClusterDirectHint Prior, string Original) placement,
            CancellationToken token)
        {
            await CursorHandoff.AdvanceToAsync(state.Metadata, placement.Intent, CursorHandoff.CursorCut.Released, token);
            var active = state.Metadata.App.Services.Require<CatalogHostState>().Current!;
            var owner = Resolve(active).Parent;
            _ = await Assert.That((owner.Owner.ToString("N"), owner.Epoch)).IsEqualTo((placement.Groups.Target, placement.Prior.Epoch + 1));
            var pair = await CreateRace.FindAsync(state.Hosts, placement.Groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, active.Revision, token);
            await VerifyValueAsync(pair.Target.Address, placement.Original, "catalog-ready", token);
            using var channel = CreateBinaryChannel(pair.Target.Address);
            var cache = new CacheWireClient(channel);
            var read = await cache.GetValueAsync(new GetValueAsyncRequest { CacheName = Cache, Key = Displaced }, cancellationToken: token);
            _ = await Assert.That(read.Found).IsFalse();
            await DynamicMinorityNativeProbe.VerifyAsync(placement.Former, placement.Prior, Cache, Displaced, token);
            var created = await SendCreateAsync(pair.Target, Hint(pair.Target), RpcOperationIdentity.New(), "new-owner-write", token);
            _ = await Assert.That(created.Added).IsTrue();
            await VerifyValueAsync(pair.Target.Address, Displaced, "new-owner-write", token);
        }

        private static async Task VerifyApplyBarrierAsync(Authority source, RangeTransferIdentity intent, CancellationToken token)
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
            Task<RangePeerFrame?>? freeze = null;
            ulong index;
            try
            {
                await entered.Task.WaitAsync(token);
                var applier = source.Committer.Applier;
                var initial = await Assert.That(applier.RangePrefix).IsNotNull();
                _ = await Assert.That(initial.ForkReplay().Latest(intent.Attempt)).IsNull();
                write = SendCreateAsync(source, Hint(source), operation, "committed-before-freeze", token);
                await (Log: log, Through: through).WaitUntilValueAsync(
                    static async (state, stopping) => (await state.Log.GetStatusAsync(stopping)).CommitIndex > state.Through,
                    token);
                var committed = await log.GetCommittedEntriesAsync(through, 1, token);
                _ = await Assert.That(committed.Count).IsEqualTo(1);
                var entry = committed[0];
                index = entry.LogIndex;
                _ = await Assert.That(RangeMutationCodec.ReadData(in entry)?.OperationId).IsEqualTo(operation);

                // ApplyRangeAsync withdraws the serving prefix before waiting on the journal barrier.
                await applier.WaitUntilAsync(static current => current.RangePrefix == null, token);
                _ = await Assert.That(applier.AppliedIndex).IsLessThan(index);
                _ = await Assert.That(write.IsCompleted).IsFalse();

                freeze = FreezeAsync(source, intent, token);
                _ = await Assert.That(freeze.IsCompleted).IsFalse();
                _ = await Assert.That((await log.GetStatusAsync(token)).LastLogIndex).IsEqualTo(index);
                _ = await Assert.That(applier.RangePrefix).IsNull();
            }
            finally
            {
                _ = release.TrySetResult();
                await barrier;
            }

            _ = await Assert.That((await write).Added).IsTrue();
            await VerifyAppliedFreezeAsync(source, intent, index, freeze, token);
        }

        private static async Task VerifyAppliedFreezeAsync(Authority source, RangeTransferIdentity intent, ulong index, Task<RangePeerFrame?> freeze, CancellationToken token)
        {
            var frozen = (await freeze)?.Record;
            _ = await Assert.That(frozen?.Step).IsEqualTo(RangeTransferStep.Freeze);
            _ = await Assert.That(frozen!.Position.Index).IsGreaterThan(index);
            var appliedPrefix = await source.Committer.Applier.WaitForStablePrefixAsync(token, frozen.Position.Index);
            var applied = appliedPrefix.ForkReplay().Latest(intent.Attempt);
            _ = await Assert.That(applied?.Position).IsEqualTo(frozen.Position);
            _ = await Assert.That(applied?.Identity).IsEqualTo(intent);
        }

        private static async Task VerifyEffectCountAsync(Authority owner, string abandoned, string original, CancellationToken token)
        {
            _ = await Assert.That(owner.Committer.Registry.TryGetLog(owner.Committer.GroupId, out var log)).IsTrue();
            var commit = (await log!.GetStatusAsync(token)).CommitIndex;
            var entries = await log.GetCommittedEntriesAsync(0, int.CreateChecked(commit), token);
            _ = await Assert.That(entries.Count).IsEqualTo(int.CreateChecked(commit));
            var applied = 0;
            foreach (var entry in entries)
            {
                if (RangeMutationCodec.ReadData(in entry) is not { } record)
                    continue;

                _ = await Assert.That(record.OperationId).IsNotEqualTo(abandoned);
                if (!string.Equals(record.CacheName, Cache, StringComparison.Ordinal) || record.MutationPayload.IsEmpty)
                    continue;

                var key = Encoding.UTF8.GetString(record.KeyPayload.Span);
                _ = await Assert.That(key).IsNotEqualTo(Displaced);
                if (string.Equals(key, original, StringComparison.Ordinal))
                    applied++;
            }

            _ = await Assert.That(applied).IsEqualTo(1);
        }

        private static async Task VerifyFrozenRaceAsync((Authority Source, Authority Target) pair, RangeTransferIdentity intent, CancellationToken token)
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var source = AttemptAsync(pair.Source, Hint(pair.Source), "source");
            var target = AttemptAsync(
                pair.Target,
                new ClusterDirectHint(pair.Target.Committer.GroupId, intent.Parent.Epoch, pair.Target.Term, true)
                {
                    Range = new NativeRangeStamp(intent.Cluster, intent.Parent.Id, intent.TargetConfiguration, intent.Attempt, RangePartitioner.Hash(Displaced)),
                },
                "target");
            gate.SetResult();
            await Task.WhenAll(source, target);
            return;

            async Task AttemptAsync(Authority leader, ClusterDirectHint hint, string value)
            {
                await gate.Task.WaitAsync(token);
                var call = SendCreateAsync(leader, hint, RpcOperationIdentity.New(), value, token);
                var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(call, TimeSpan.FromSeconds(10), TimeProvider.System, token);
                _ = await Assert.That(error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue().Because(error.Message);
            }
        }

        private static async Task VerifyLaggingPromotionAsync(
            (ServerApplication App, Uri Address)[] hosts,
            ReplicaNetworkFaults network,
            Authority source,
            (RangeTransferIdentity Intent, ulong Revision) move,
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
            var barrier = HoldSnapshotAsync(candidate, entered, release, token);
            var id = catalog.LocalNodeId;
            var handler = candidate.Services.Require<IRangeHandoffHandler>();
            try
            {
                await entered.Task.WaitAsync(token);
                var (operation, freeze) = await WriteAndFreezeAsync(source, move.Intent, token);
                var fence = freeze.Position;
                await (Log: first!, fence.Index).WaitUntilValueAsync(
                    static async (state, stopping) => (await state.Log.GetStatusAsync(stopping)).EffectiveCommitIndex >= state.Index,
                    token);
                var entries = (await first!.ReadEntriesAsync(fence.Index - 1, 1, token)).Entries;
                _ = await Assert.That(entries.Count).IsEqualTo(1);
                _ = await Assert.That(RangeMutationCodec.ReadData(entries[0])?.OperationId).IsEqualTo(operation);
                network.AdmitOnlyCandidate(group, id);
                using var partition = network.HoldAppend(source.App.Services.Require<CatalogHostState>().LocalNodeId, group, RpcOperationIdentity.New());
                partition.Isolate();
                await WaitForVotesAsync(first, second!, id, source.Term, token);
                _ = await Assert.That((await first.GetStatusAsync(token)).LastAppliedIndex).IsLessThan(entries[0].LogIndex);
                var capture = new RangePeerFrame
                {
                    Action = RangePeerAction.Export,
                    Group = move.Intent.Parent.Owner,
                    Identity = move.Intent,
                    Record = freeze,
                    Term = (await first.GetStatusAsync(token)).CurrentTerm,
                    Session = Guid.NewGuid(),
                };
                _ = await Assert.That(capture.IsRequest()).IsTrue();
                _ = await Assert.That(await handler.ExecuteRangeAsync(id, capture, token)).IsNull();
                _ = release.TrySetResult();
                var promoted = await FindLeaderAsync(hosts, group, source.App, token);
                _ = await Assert.That(promoted.Address).IsEqualTo(replicas[0].Address);
                _ = await Assert.That(promoted.Committer.Applier.AppliedIndex).IsGreaterThanOrEqualTo(fence.Index);
                _ = await Assert.That(promoted.Term).IsEqualTo(capture.Term);
                var exported = await handler.ExecuteRangeAsync(id, capture, token);
                _ = await Assert.That(exported?.Action).IsEqualTo(RangePeerAction.Export);
                _ = await Assert.That(exported!.Record!.Encode().AsSpan().SequenceEqual(freeze.Encode())).IsTrue();
                _ = await Assert.That(exported.Bytes.IsEmpty).IsFalse();
            }
            finally
            {
                network.RestoreCandidates();
                _ = release.TrySetResult();
                await barrier;
            }
        }

        private static async Task VerifyRejectedAsync(Task abandoned, CancellationToken token)
        {
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(abandoned, TimeSpan.FromSeconds(20), TimeProvider.System, token);
            _ = await Assert.That(failure.StatusCode is FrameStatus.Aborted or FrameStatus.FailedPrecondition or FrameStatus.Unavailable or FrameStatus.DeadlineExceeded).IsTrue()
                            .Because(failure.Message);
        }

        private static async Task VerifyReplacementAsync(Authority elected, FollowerLogEntry abandoned, string operation, CancellationToken token)
        {
            _ = await Assert.That(elected.Term).IsGreaterThan(abandoned.Term);
            _ = await Assert.That(elected.Committer.Registry.TryGetLog(elected.Committer.GroupId, out var leader)).IsTrue();
            var committed = await leader!.GetCommittedEntriesAsync(abandoned.LogIndex - 1, 1, token);
            _ = await Assert.That(committed.Count).IsEqualTo(1);
            var recovered = committed[0];
            _ = await Assert.That((recovered.LogIndex, recovered.Term)).IsEqualTo((abandoned.LogIndex, elected.Term));
            var canonical = RangeMutationCodec.ReadData(in recovered);
            _ = await Assert.That(canonical?.OperationId).IsNotEqualTo(operation);
            _ = await Assert.That(canonical?.MutationKind).IsEqualTo(ReplicaMutationKinds.LeaderNoop);
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(
                $"Source {elected.Committer.GroupId} replaced index {abandoned.LogIndex} from term {abandoned.Term} with term {recovered.Term}.".AsMemory(),
                token);
        }

        private static async Task VerifyUncommittedAsync(Authority source, ulong index, CancellationToken token)
        {
            _ = await Assert.That(source.Committer.Registry.TryGetLog(source.Committer.GroupId, out var local)).IsTrue();
            await (Log: local!, index, source.Term).WaitUntilValueAsync(
                static async (state, stopping) => await state.Log.GetTermAtAsync(state.index, stopping) == state.Term,
                token);
            _ = await Assert.That((await local!.GetStatusAsync(token)).CommitIndex).IsLessThan(index);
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

        private static async Task<(string Operation, RangeTransferRecord Freeze)> WriteAndFreezeAsync(Authority source, RangeTransferIdentity intent, CancellationToken token)
        {
            var operation = RpcOperationIdentity.New();
            var added = await SendCreateAsync(source, Hint(source), operation, "committed-before-freeze", token);
            _ = await Assert.That(added.Added).IsTrue();
            await VerifyValueAsync(source.Address, Displaced, "committed-before-freeze", token);
            var frozen = await FreezeAsync(source, intent, token);
            _ = await Assert.That(frozen?.Record?.Step).IsEqualTo(RangeTransferStep.Freeze);
            return (operation, frozen!.Record!);
        }
    }
}
