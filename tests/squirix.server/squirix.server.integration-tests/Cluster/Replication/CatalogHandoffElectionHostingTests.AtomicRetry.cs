using System;
using System.Linq;
using System.Net;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    /// <summary>Replay a lost batch reply on the elected leader without deleting either replacement value.</summary>
    /// <param name="replicas">Number of voting replicas.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(90_000)]
    public Task AtomicRetrySurvivesElection(int replicas, CancellationToken token) =>
        RunHandoffAsync(default, token, replicas: replicas, probe: VerifyAtomicRetryAsync);

    private static async Task VerifyAtomicRetryAsync(
        (ServerApplication App, Uri Address)[] nodes, CursorHosts control, CancellationToken token)
    {
        var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
        var catalog = metadata.App.Services.Require<CatalogHostState>();
        await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
        var view = catalog.Current!;
        var route = view.Ranges!.Routes.First();
        var source = await FindLeaderAsync(nodes, route.Owner.ToString("N"), null, token);
        await WaitForCatalogAsync(source, view.Revision, token);
        var first = CatalogElectionHostingTests.KeyInRange(route, "atomic-left");
        var second = CatalogElectionHostingTests.KeyInRange(route, "atomic-right");
        await CursorWire.WriteNativeAsync(source, route.Epoch, first, "one", token);
        await CursorWire.WriteNativeAsync(source, route.Epoch, second, "two", token);
        await LoseAtomicReplyAsync(nodes, source, (first, second), new AtomicRemoveHistory(), token);
    }

    private static async Task LoseAtomicReplyAsync(
        (ServerApplication App, Uri Address)[] nodes, Authority source, (string First, string Second) keys,
        AtomicRemoveHistory history, CancellationToken token)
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
        var address = source.Address;
        int invoked;
        int lostAt;
        await using (var proxy = TcpPartitionProxy.StartListening(new IPEndPoint(IPAddress.Loopback, address.Port), token))
        {
            using var caller = CreateBinaryChannel(new UriBuilder(address) { Port = proxy.ListenEndPoint.Port }.Uri);
            var read = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = first };
            var initial = await CursorWire.ExchangeAsync(caller, in hint, BinaryOperation.GetValue, read, GetValueAsyncResponse.Parser, token);
            _ = await Assert.That(initial.Found).IsTrue();
            proxy.Hold(ProxyDirection.UpstreamToClient);
            invoked = history.Begin();
            var pending = CursorWire.ExchangeAsync(caller, in hint, BinaryOperation.AtomicRemove, request, AtomicRemoveResponse.Parser, token);
            await proxy.WaitUntilHeldAsync(ProxyDirection.UpstreamToClient, token);
            _ = await Assert.That(pending.IsCompleted).IsFalse();
            await Task.WhenAll(CheckAsync(source, first, null), CheckAsync(source, second, null));
            await proxy.PartitionAsync();
            var lost = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(8), TimeProvider.System, token);
            lostAt = history.Begin();
            _ = await Assert.That(lost.StatusCode).IsEqualTo(FrameStatus.Unavailable);
        }

        await source.App.DisposeAsync();
        var next = await FindLeaderAsync(nodes, source.Committer.GroupId, source.App, token, TimeSpan.FromSeconds(35));
        _ = await Assert.That(next.Term).IsGreaterThan(source.Term);
        await WaitForCatalogAsync(next, view.Revision, token);
        await CheckAsync(next, first, null);
        await CheckAsync(next, second, null);
        var restore = history.Begin();
        await CursorWire.WriteNativeAsync(next, route.Epoch, first, "new-one", token);
        history.End(restore, AtomicRemoveHistory.Action.RestoreFirst, 1);
        restore = history.Begin();
        await CursorWire.WriteNativeAsync(next, route.Epoch, second, "new-two", token);
        history.End(restore, AtomicRemoveHistory.Action.RestoreSecond, 2);
        using var retry = CreateBinaryChannel(next.Address);
        var successorHint = CursorWire.DirectHint(next, CursorWire.Cache, first, route.Epoch);
        var retryAt = history.Begin();
        var replay = await CursorWire.ExchangeAsync(retry, in successorHint, BinaryOperation.AtomicRemove, request, AtomicRemoveResponse.Parser, token);
        _ = await Assert.That(replay.Removed).IsEqualTo(2U);
        history.End(invoked, AtomicRemoveHistory.Action.Remove, checked((int)replay.Removed));
        await CheckAsync(next, first, "new-one");
        await CheckAsync(next, second, "new-two");
        var events = history.Snapshot();
        var order = AtomicRemoveHistory.Witness(events);
        var evidence = new { first, second, request.OperationId, invoked, lostAt, retryAt, previous = source.Term, elected = next.Term, events, order };
        await Console.Out.WriteLineAsync(("atomic-history " + JsonSerializer.Serialize(evidence)).AsMemory(), token);
        _ = await Assert.That(order).IsNotNull();

        await Console.Out.WriteLineAsync($"atomic-retry id={request.OperationId} term={source.Term}->{next.Term} removed={replay.Removed} replacements=2".AsMemory(), token);

        async Task CheckAsync(Authority leader, string key, string? expected)
        {
            using var observer = CreateBinaryChannel(leader.Address);
            var direct = CursorWire.DirectHint(leader, CursorWire.Cache, key, route.Epoch);
            var read = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
            var start = history.Begin();
            var value = await CursorWire.ExchangeAsync(observer, in direct, BinaryOperation.GetValue, read, GetValueAsyncResponse.Parser, token);
            _ = await Assert.That(value.Found).IsEqualTo(expected != null);
            if (expected == null)
            {
                history.End(start, key == first ? AtomicRemoveHistory.Action.ReadFirst : AtomicRemoveHistory.Action.ReadSecond, 0);
            }
            else
            {
                _ = await Assert.That(Encoding.UTF8.GetString(value.Value!.BinaryValue.Span)).IsEqualTo(expected);
                history.End(start, key == first ? AtomicRemoveHistory.Action.ReadFirst : AtomicRemoveHistory.Action.ReadSecond, key == first ? 1 : 2);
            }
        }
    }
}
