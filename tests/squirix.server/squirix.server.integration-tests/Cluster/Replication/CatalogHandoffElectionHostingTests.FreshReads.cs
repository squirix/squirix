using System;
using System.Diagnostics;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private sealed class FreshReads : IAsyncDisposable
    {
        private const string Hit = "fresh-hit" + DefaultTag;
        private const string Original = "before-handoff";
        private const string Updated = "after-handoff";
        private const string Deleted = "fresh-deleted" + DefaultTag;

        private readonly ClusterDirectHint _hint;
        private readonly PublicBinaryChannel _native;
        private readonly RespSocketProbe _resp;

        private FreshReads(Authority leader, ulong epoch, RespSocketProbe resp)
        {
            _hint = new ClusterDirectHint(leader.Committer.GroupId, epoch, leader.Term);
            _native = CreateBinaryChannel(leader.Address);
            _resp = resp;
        }

        public async ValueTask DisposeAsync()
        {
            _native.Dispose();
            await _resp.DisposeAsync();
        }

        internal static async Task<FreshReads> OpenAsync(Authority leader, ulong epoch, CancellationToken token) =>
            new(leader, epoch, await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(leader.App), token));

        internal static Task SeedAsync(Authority source, ulong epoch, CancellationToken token) =>
            Task.WhenAll(
                CursorWire.WriteNativeAsync(source, epoch, Hit, Original, token),
                CursorWire.WriteNativeAsync(source, epoch, Deleted, Original, token));

        internal static async Task ChangeAsync(Authority target, ulong epoch, CancellationToken token)
        {
            await CursorWire.WriteNativeAsync(target, epoch, Hit, Updated, token);
            using var writer = CreateBinaryChannel(target.Address);
            var deletion = new RemoveAsyncRequest { OperationId = RpcOperationIdentity.New(), CacheName = CursorWire.Cache, Key = Deleted };
            var result = await new CacheWireClient(writer).RemoveAsync(deletion, cancellationToken: token);
            _ = await Assert.That(result.Removed).IsTrue();
        }

        internal static async Task VerifyRetiredAsync((Task Source, Task Target) held, Task afterElection, CancellationToken token)
        {
            foreach (var confirmation in new[] { held.Source, held.Target, afterElection })
            {
                var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(confirmation, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That(refusal.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue();
            }
        }

        internal static async Task AfterAckAsync(FreshReads stale, FreshReads current, long acknowledged, CancellationToken token)
        {
            var staleStart = Stopwatch.GetTimestamp();
            var oldRoute = stale.VerifyRefusalAsync(token);
            var currentStart = Stopwatch.GetTimestamp();
            var newRoute = current.VerifyValuesAsync(true, token);
            await Task.WhenAll(oldRoute, newRoute);
            _ = await Assert.That(staleStart >= acknowledged && currentStart >= acknowledged).IsTrue();
            var trace = $"fresh-reads ack={acknowledged} staleStart={staleStart} currentStart={currentStart} former=refused current={Updated} deleted=miss";
            await Console.Out.WriteLineAsync(trace.AsMemory(), token);
        }

        internal async Task VerifyRefusalAsync(CancellationToken token)
        {
            var pipe = ReadPipelineAsync(token);
            await Task.WhenAll(RejectAsync(Hit, token), RejectAsync(Deleted, token));
            foreach (var reply in await pipe)
            {
                _ = await Assert.That(reply?.StartsWith("-MOVED ", StringComparison.Ordinal) == true ||
                                      reply?.StartsWith("-ASK ", StringComparison.Ordinal) == true ||
                                      reply?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true).IsTrue().Because(reply ?? "<null>");
            }
        }

        internal async Task VerifyValuesAsync(bool changed, CancellationToken token)
        {
            // Native GetMany fans out individual GETs. Repeat a key to check positions even when responses race.
            var pipe = ReadPipelineAsync(token);
            var values = await Task.WhenAll(ReadAsync(Hit, token), ReadAsync(Deleted, token), ReadAsync(Hit, token));
            var expected = changed ? Updated : Original;
            _ = await Assert.That(values[1].Found).IsEqualTo(!changed);
            if (!changed)
                _ = await Assert.That(Encoding.UTF8.GetString(values[1].Value!.BinaryValue.Span)).IsEqualTo(Original);

            foreach (var index in new[] { 0, 2 })
            {
                _ = await Assert.That(values[index].Found).IsTrue();
                _ = await Assert.That(Encoding.UTF8.GetString(values[index].Value!.BinaryValue.Span)).IsEqualTo(expected);
            }

            var replies = await pipe;
            _ = await Assert.That((replies[0], replies[1], replies[2], replies[3], replies[4])).IsEqualTo((expected, changed ? "$-1" : Original, ":1", changed ? ":0" : ":1", expected));
        }

        private Task<string?[]> ReadPipelineAsync(CancellationToken token) =>
            _resp.SendPipelineAsync([["GET", Hit], ["GET", Deleted], ["EXISTS", Hit], ["EXISTS", Deleted], ["GET", Hit]], token);

        private Task<GetValueAsyncResponse> ReadAsync(string key, CancellationToken token)
        {
            var read = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
            var call = new ClusterDirectCall { Operation = BinaryOperation.GetValue, Hint = _hint, PayloadMessage = read };
            return _native.ExchangeAsync(BinaryOperation.ClusterCall, call, GetValueAsyncResponse.Parser, null, token);
        }

        private async Task RejectAsync(string key, CancellationToken token)
        {
            var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(ReadAsync(key, token), TimeSpan.FromSeconds(8), TimeProvider.System, token);
            _ = await Assert.That(refusal.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue();
        }
    }
}
