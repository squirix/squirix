using System;
using System.Net;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal sealed partial class ParallelSlots
    {
        private sealed class CutProbe
        {
            private const string Initial = "catalog-ready";
            private readonly CursorHosts _control;
            private readonly (ServerApplication App, Uri Address)[] _hosts;
            private readonly ReplicaNetworkFaults _network;
            private readonly ParallelSchedule _schedule;

            internal CutProbe((ServerApplication App, Uri Address)[] hosts, CursorHosts control, ReplicaNetworkFaults network, ParallelSchedule schedule)
            {
                _hosts = hosts;
                _control = control;
                _network = network;
                _schedule = schedule;
            }

            internal async Task RunAsync(CancellationToken token)
            {
                var view = await PrepareAsync(_hosts, token);
                var range = view.Ranges!.Routes[0];
                var key = KeyInRange(in range, "cut");
                var target = view.Ranges.Routes[3].Owner;
                var source = await FindLeaderAsync(_hosts, range.Owner.ToString("N"), null, token);
                await WaitForCatalogAsync(source, view.Revision, token);
                using (var channel = CreateBinaryChannel(source.Address))
                    _ = await new CacheWireClient(channel).SetEntryAsync(CreateWrite(key), cancellationToken: token);

                var metadata = await FindLeaderAsync(_hosts, CatalogLogCommand.GroupId, null, token);
                var move = await CursorHandoff.ReserveRangeAsync(metadata, range, target, Guid.NewGuid(), null, null, token);
                var before = await InterruptAsync(source, key, Initial, "source", token);
                metadata = await FindLeaderAsync(_hosts, CatalogLogCommand.GroupId, null, token);
                await WaitForCatalogAsync(metadata, view.Revision + 1, token);
                metadata = await CursorHandoff.ReleaseSetupAsync(_hosts, metadata, move, token);
                var published = metadata.App.Services.Require<CatalogHostState>().Current!;
                var route = published.Ranges!.Routes[0];
                _ = await Assert.That((route.Owner, route.Epoch)).IsEqualTo((target, range.Epoch + 1));
                var owner = await FindLeaderAsync(_hosts, target.ToString("N"), null, token);
                await WaitForCatalogAsync(owner, published.Revision, token);
                var after = await InterruptAsync(owner, key, before, "target", token);
                await _control.RestartWithoutGenesisAsync(token);
                var restored = await FindLeaderAsync(_hosts, target.ToString("N"), null, token);
                await WaitForCatalogAsync(restored, published.Revision, token);
                await ReadAsync(restored, key, after, token);
            }

            private static async Task ReadAsync(Authority leader, string key, string value, CancellationToken token)
            {
                using var channel = CreateBinaryChannel(leader.Address);
                var request = new GetEntryAsyncRequest { CacheName = "default", Key = key };
                var read = await new CacheWireClient(channel).GetEntryAsync(request, cancellationToken: token);
                _ = await Assert.That(read.Entry?.Value?.StringValue).IsEqualTo(value);
            }

            private static Task HoldApplyAsync(Authority leader, TaskCompletionSource entered, TaskCompletionSource release, CancellationToken token) =>
                leader.App.Services.Require<IJournalCoordinator>().ExecuteUnderSnapshotBarrierAsync(
                    (Entered: entered, Release: release),
                    static (gate, _, stopping) =>
                    {
                        gate.Entered.SetResult();
                        return new ValueTask(gate.Release.Task.WaitAsync(stopping));
                    },
                    token).AsTask();

            private async Task<string> InterruptAsync(Authority leader, string key, string prior, string nextValue, CancellationToken token)
            {
                await using var proxy = TcpPartitionProxy.StartListening(new IPEndPoint(IPAddress.Loopback, leader.Address.Port), token);
                using var channel = CreateBinaryChannel(new UriBuilder(leader.Address) { Port = proxy.ListenEndPoint.Port }.Uri);
                var client = new CacheWireClient(channel);
                var read = await client.GetEntryAsync(new GetEntryAsyncRequest { CacheName = "default", Key = key }, cancellationToken: token);
                _ = await Assert.That(read.Entry?.Value?.StringValue).IsEqualTo(prior);
                var request = CreateWrite(key);
                request.Entry = new CacheEntryWire { Value = new CacheValue { StringValue = nextValue } };
                var group = leader.Committer.GroupId;
                var node = leader.App.Services.Require<CatalogHostState>().LocalNodeId;
                using var hold = _network.HoldAppend(node, group, _schedule == ParallelSchedule.AppendCut ? request.OperationId : RpcOperationIdentity.New());
                var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var barrier = _schedule == ParallelSchedule.CommitCut ? HoldApplyAsync(leader, entered, release, token) : Task.CompletedTask;
                try
                {
                    if (_schedule == ParallelSchedule.CommitCut)
                        await entered.Task.WaitAsync(token);
                    return await StopAtCutAsync(leader, (proxy, client, request), (hold, release), (prior, nextValue), token);
                }
                finally
                {
                    _ = release.TrySetResult();
                    await barrier;
                }
            }

            private async Task<string> StopAtCutAsync(
                Authority leader,
                (TcpPartitionProxy Proxy, CacheWireClient Client, SetEntryAsyncRequest Request) io,
                (ReplicaNetworkFaults.HeldAppend Hold, TaskCompletionSource Release) gate,
                (string Prior, string Next) values,
                CancellationToken token)
            {
                var hold = gate.Hold;
                var group = leader.Committer.GroupId;
                _ = await Assert.That(leader.Committer.Registry.TryGetLog(group, out var found)).IsTrue();
                var log = found!;
                var through = (await log.GetStatusAsync(token)).CommitIndex;
                if (_schedule == ParallelSchedule.ReplyCut)
                    io.Proxy.Hold(ProxyDirection.UpstreamToClient);
                var write = io.Client.SetEntryAsync(io.Request, cancellationToken: token);
                var index = await WitnessAsync(leader, log, hold, (io.Proxy, io.Request.OperationId, through), token);
                _ = await Assert.That(write.IsCompleted).IsFalse();
                hold.Isolate();
                var stopping = leader.App.DisposeAsync().AsTask();
                try
                {
                    var successor = await FindLeaderAsync(_hosts, group, leader.App, token);
                    _ = await Assert.That(successor.Term).IsGreaterThan(leader.Term);
                    var expected = _schedule == ParallelSchedule.AppendCut ? values.Prior : values.Next;
                    await ReadAsync(successor, io.Request.Key, expected, token);
                    await io.Proxy.PartitionAsync();
                    _ = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(write, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                    await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(
                        $"cut={_schedule} role={values.Next} group={group} op={io.Request.OperationId} index={index} term={leader.Term} successor={successor.Term}".AsMemory(),
                        token);
                    return expected;
                }
                finally
                {
                    _ = gate.Release.TrySetResult();
                    hold.Release();
                    await stopping;
                    hold.Heal();
                    await _control.RestartAsync(leader.Address, token);
                }
            }

            private async Task<ulong> WitnessAsync(
                Authority leader,
                IFollowerLog log,
                ReplicaNetworkFaults.HeldAppend hold,
                (TcpPartitionProxy Proxy, string Operation, ulong Through) pending,
                CancellationToken token)
            {
                if (_schedule == ParallelSchedule.AppendCut)
                {
                    var entry = await hold.WaitForEntryAsync(token);
                    _ = await Assert.That(entry.Term).IsEqualTo(leader.Term);
                    await (Log: log, entry.LogIndex, leader.Term).WaitUntilValueAsync(
                        static async (state, stopping) => await state.Log.GetTermAtAsync(state.LogIndex, stopping) == state.Term,
                        token);
                    _ = await Assert.That((await log.GetStatusAsync(token)).CommitIndex).IsLessThan(entry.LogIndex);
                    return entry.LogIndex;
                }

                if (_schedule == ParallelSchedule.ReplyCut)
                    await pending.Proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
                await (Log: log, pending.Through).WaitUntilValueAsync(
                    static async (state, stopping) => (await state.Log.GetStatusAsync(stopping)).CommitIndex > state.Through,
                    token);
                var committed = await log.GetCommittedEntriesAsync(pending.Through, 1, token);
                _ = await Assert.That(committed.Count).IsEqualTo(1);
                var mutation = committed[0];
                _ = await Assert.That(RangeMutationCodec.ReadData(in mutation)?.OperationId).IsEqualTo(pending.Operation);
                _ = await Assert.That(mutation.Term).IsEqualTo(leader.Term);
                var applied = leader.Committer.Applier.AppliedIndex;
                if (_schedule == ParallelSchedule.CommitCut)
                    _ = await Assert.That(applied).IsLessThan(mutation.LogIndex);
                else
                    _ = await Assert.That(applied).IsGreaterThanOrEqualTo(mutation.LogIndex);
                return mutation.LogIndex;
            }
        }
    }
}
