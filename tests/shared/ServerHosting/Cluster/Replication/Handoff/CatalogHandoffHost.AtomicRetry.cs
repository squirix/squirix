using System;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static class AtomicRetry
    {
        internal static async Task LoseAtomicReplyAsync(
            (ServerApplication App, Uri Address)[] nodes,
            Authority source,
            (string First, string Second) keys,
            AtomicRemoveHistory history,
            CancellationToken token,
            CursorHosts? recovery = null)
        {
            var (first, second) = keys;
            var view = source.App.Services.Require<CatalogHostState>().Current!;
            _ = await Assert.That(NativeRangeAuthority.TryResolve(view, CursorWire.Cache, first, out var active)).IsTrue();
            var route = active.Parent;
            var request = new AtomicRemoveRequest
            {
                CacheName = CursorWire.Cache,
                OperationId = RpcOperationIdentity.New(),
                Keys = { first, second },
            };
            var hint = CursorWire.DirectHint(source, CursorWire.Cache, first, route.Epoch);
            var (invoked, lostAt) = await InterruptAtomicAsync(source, keys, hint, request, history, CheckAsync, token);
            await source.App.DisposeAsync();
            var next = await FindLeaderAsync(nodes, source.Committer.GroupId, source.App, token, TimeSpan.FromSeconds(35));
            _ = await Assert.That(next.Term).IsGreaterThan(source.Term);
            await WaitForCatalogAsync(next, view.Revision, token);
            await CheckAsync(next, first, null);
            await CheckAsync(next, second, null);
            await RestoreKeysAsync(next, route.Epoch, keys, history, token);
            using var retry = CreateBinaryChannel(next.Address);
            var successorHint = CursorWire.DirectHint(next, CursorWire.Cache, first, route.Epoch);
            var retryAt = history.Begin();
            var replay = await CursorWire.ExchangeAsync(retry, in successorHint, BinaryOperation.AtomicRemove, request, AtomicRemoveResponse.Parser, token);
            _ = await Assert.That(replay.Removed).IsEqualTo(2U);
            history.End(invoked, AtomicRemoveHistory.Action.Remove, int.CreateChecked(replay.Removed));
            await CheckAsync(next, first, "new-one");
            await CheckAsync(next, second, "new-two");
            var restart = 0;
            if (recovery != null)
            {
                // Reopen the original voter before stopping the entire cluster on its existing volumes.
                await recovery.RestartAsync(source.Address, token);
                restart = history.Begin();
                await recovery.RestartWithoutGenesisAsync(token);
                await VerifyRecoveredAsync(nodes, next, (view.Revision, route.Epoch), request, CheckAsync, token);
            }

            var events = history.Snapshot();
            var order = AtomicRemoveHistory.Witness(events);
            var evidence = new AtomicEvidence(first, second, request.OperationId, invoked, lostAt, retryAt, source.Term, next.Term, restart, events, order);
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(("atomic-history " + JsonSerializer.Serialize(evidence, EvidenceJsonContext.Default.AtomicEvidence)).AsMemory(), token);
            _ = await Assert.That(order).IsNotNull();

            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync($"atomic-retry id={request.OperationId} term={source.Term}->{next.Term} removed={replay.Removed} replacements=2".AsMemory(), token);
            return;

            Task CheckAsync(Authority leader, string key, string? expected)
            {
                return ObserveAsync(leader, key, expected, first, route.Epoch, history, token);
            }
        }

        internal static async Task VerifyAtomicRetryAsync((ServerApplication App, Uri Address)[] nodes, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await CatalogElectionDiagnostics.WaitForInitialRangesAsync(nodes, catalog, token);
            var view = catalog.Current!;
            var route = view.Ranges!.Routes[0];
            var source = await FindLeaderAsync(nodes, route.Owner.ToString("N"), null, token);
            await WaitForCatalogAsync(source, view.Revision, token);
            var first = CatalogTestHost.KeyInRange(in route, "atomic-left");
            var second = CatalogTestHost.KeyInRange(in route, "atomic-right");
            await CursorWire.WriteNativeAsync(source, route.Epoch, first, "one", token);
            await CursorWire.WriteNativeAsync(source, route.Epoch, second, "two", token);
            await LoseAtomicReplyAsync(nodes, source, (first, second), new AtomicRemoveHistory(), token);
        }

        private static async Task ObserveAsync(Authority leader, string key, string? expected, string first, ulong epoch, AtomicRemoveHistory history, CancellationToken token)
        {
            using var observer = CreateBinaryChannel(leader.Address);
            var direct = CursorWire.DirectHint(leader, CursorWire.Cache, key, epoch);
            var read = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
            var start = history.Begin();
            var value = await CursorWire.ExchangeAsync(observer, in direct, BinaryOperation.GetValue, read, GetValueAsyncResponse.Parser, token);
            _ = await Assert.That(value.Found).IsEqualTo(expected != null);
            if (expected == null)
            {
                history.End(start, string.Equals(key, first, StringComparison.Ordinal) ? AtomicRemoveHistory.Action.ReadFirst : AtomicRemoveHistory.Action.ReadSecond, 0);
            }
            else
            {
                _ = await Assert.That(Encoding.UTF8.GetString(value.Value!.BinaryValue.Span)).IsEqualTo(expected);
                history.End(
                    start,
                    string.Equals(key, first, StringComparison.Ordinal) ? AtomicRemoveHistory.Action.ReadFirst : AtomicRemoveHistory.Action.ReadSecond,
                    string.Equals(key, first, StringComparison.Ordinal) ? 1 : 2);
            }
        }

        private static async Task VerifyRecoveredAsync(
            (ServerApplication App, Uri Address)[] nodes,
            Authority next,
            (ulong Revision, ulong Epoch) range,
            AtomicRemoveRequest request,
            Func<Authority, string, string?, Task> check,
            CancellationToken token)
        {
            var restored = await FindLeaderAsync(nodes, next.Committer.GroupId, null, token);
            _ = await Assert.That(restored.Term).IsGreaterThan(next.Term);
            await WaitForCatalogAsync(restored, range.Revision, token);
            using var channel = CreateBinaryChannel(restored.Address);
            var restoredHint = CursorWire.DirectHint(restored, CursorWire.Cache, request.Keys[0], range.Epoch);
            var recovered = await CursorWire.ExchangeAsync(channel, in restoredHint, BinaryOperation.AtomicRemove, request, AtomicRemoveResponse.Parser, token);
            _ = await Assert.That(recovered.Removed).IsEqualTo(2U);
            await check(restored, request.Keys[0], "new-one");
            await check(restored, request.Keys[1], "new-two");
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync($"atomic-recovery id={request.OperationId} term={restored.Term} removed={recovered.Removed} replacements=2".AsMemory(), token);
        }

        private static async Task<(int Invoked, int LostAt)> InterruptAtomicAsync(
            Authority source,
            (string First, string Second) keys,
            ClusterDirectHint hint,
            AtomicRemoveRequest request,
            AtomicRemoveHistory history,
            Func<Authority, string, string?, Task> check,
            CancellationToken token)
        {
            var address = source.Address;
            await using var proxy = TcpPartitionProxy.StartListening(new IPEndPoint(IPAddress.Loopback, address.Port), token);
            using var caller = CreateBinaryChannel(new UriBuilder(address) { Port = proxy.ListenEndPoint.Port }.Uri);
            return await LoseAtomicRemoveReplyAsync((proxy, caller), (source, keys.First, keys.Second), hint, request, history, check, token);
        }

        private static async Task<(int Invoked, int LostAt)> LoseAtomicRemoveReplyAsync(
            (TcpPartitionProxy Proxy, PublicBinaryChannel Caller) connection,
            (Authority Source, string First, string Second) state,
            ClusterDirectHint hint,
            AtomicRemoveRequest request,
            AtomicRemoveHistory history,
            Func<Authority, string, string?, Task> check,
            CancellationToken token)
        {
            var (proxy, caller) = connection;
            var (source, first, second) = state;
            var read = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = first };
            var initial = await CursorWire.ExchangeAsync(caller, in hint, BinaryOperation.GetValue, read, GetValueAsyncResponse.Parser, token);
            _ = await Assert.That(initial.Found).IsTrue();
            proxy.Hold(ProxyDirection.UpstreamToClient);
            var invoked = history.Begin();
            var pending = CursorWire.ExchangeAsync(caller, in hint, BinaryOperation.AtomicRemove, request, AtomicRemoveResponse.Parser, token);
            await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
            _ = await Assert.That(pending.IsCompleted).IsFalse();
            await Task.WhenAll(check(source, first, null), check(source, second, null));
            await proxy.PartitionAsync();
            var lost = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(8), TimeProvider.System, token);
            var lostAt = history.Begin();
            _ = await Assert.That(lost.StatusCode).IsEqualTo(FrameStatus.Unavailable);
            return (invoked, lostAt);
        }

        private static async Task RestoreKeysAsync(Authority next, ulong epoch, (string First, string Second) keys, AtomicRemoveHistory history, CancellationToken token)
        {
            var (first, second) = keys;
            var restore = history.Begin();
            await CursorWire.WriteNativeAsync(next, epoch, first, "new-one", token);
            history.End(restore, AtomicRemoveHistory.Action.RestoreFirst, 1);
            restore = history.Begin();
            await CursorWire.WriteNativeAsync(next, epoch, second, "new-two", token);
            history.End(restore, AtomicRemoveHistory.Action.RestoreSecond, 2);
        }
    }
}
