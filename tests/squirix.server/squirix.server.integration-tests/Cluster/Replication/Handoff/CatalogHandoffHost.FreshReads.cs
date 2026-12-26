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
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Support.CatalogTestHost;
using static Squirix.Server.IntegrationTests.Support.NodeIntegrationTestBase;

namespace Squirix.Server.IntegrationTests.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private sealed class FreshReads : IAsyncDisposable
    {
        private const string Original = "before-handoff";
        private const string Updated = "after-handoff";
        private readonly string _deleted;
        private readonly ClusterDirectHint _deletedHint;
        private readonly string _hit;

        private readonly ClusterDirectHint _hitHint;
        private readonly PublicBinaryChannel _native;
        private readonly RespSocketProbe _resp;

        private FreshReads(Authority leader, ulong epoch, in RangeRoute range, RespSocketProbe resp)
        {
            _hit = KeyInRange(in range, "fresh-hit");
            _deleted = KeyInRange(in range, "fresh-deleted");
            _deletedHint = CursorWire.DirectHint(leader, CursorWire.Cache, _deleted, epoch);
            _hitHint = CursorWire.DirectHint(leader, CursorWire.Cache, _hit, epoch);
            _native = CreateBinaryChannel(leader.Address);
            _resp = resp;
        }

        public async ValueTask DisposeAsync()
        {
            _native.Dispose();
            await _resp.DisposeAsync();
        }

        internal static async Task AfterAckAsync(FreshReads stale, FreshReads current, long acknowledged, CancellationToken token)
        {
            var staleStart = Stopwatch.GetTimestamp();
            var oldRoute = stale.VerifyFormerAsync(token);
            var currentStart = Stopwatch.GetTimestamp();
            var newRoute = current.VerifyValuesAsync(true, token);
            await Task.WhenAll(oldRoute, newRoute);
            _ = await Assert.That(staleStart >= acknowledged && currentStart >= acknowledged).IsTrue();
            var trace =
                $"fresh-reads ack={acknowledged} staleStart={staleStart} currentStart={currentStart} formerNative=refused formerResp=forwarded current={Updated} deleted=miss";
            await TestContext.GetRequiredCurrent().OutputWriter.WriteLineAsync(trace.AsMemory(), token);
        }

        internal static async Task ChangeAsync(Authority target, ulong epoch, RangeRoute range, CancellationToken token)
        {
            await CursorWire.WriteNativeAsync(target, epoch, KeyInRange(in range, "fresh-hit"), Updated, token);
            using var writer = CreateBinaryChannel(target.Address);
            var deletion = new RemoveAsyncRequest { OperationId = RpcOperationIdentity.New(), CacheName = CursorWire.Cache, Key = KeyInRange(in range, "fresh-deleted") };
            var result = await new CacheWireClient(writer).RemoveAsync(deletion, cancellationToken: token);
            _ = await Assert.That(result.Removed).IsTrue();
        }

        internal static async Task<FreshReads> OpenAsync(Authority leader, ulong epoch, RangeRoute range, CancellationToken token) => new(
            leader,
            epoch,
            in range,
            await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(leader.App), token));

        internal static Task SeedAsync(Authority source, ulong epoch, in RangeRoute range, CancellationToken token) => Task.WhenAll(
            CursorWire.WriteNativeAsync(source, epoch, KeyInRange(in range, "fresh-hit"), Original, token),
            CursorWire.WriteNativeAsync(source, epoch, KeyInRange(in range, "fresh-deleted"), Original, token));

        internal static async Task VerifyRetiredAsync((Task Source, Task Target) held, Task afterElection, CancellationToken token)
        {
            foreach (var confirmation in new[] { held.Source, held.Target, afterElection })
            {
                var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(confirmation, TimeSpan.FromSeconds(8), TimeProvider.System, token);
                _ = await Assert.That(refusal.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue();
            }
        }

        internal async Task VerifyRefusalAsync(CancellationToken token)
        {
            var pipe = ReadPipelineAsync(token);
            await Task.WhenAll(RejectAsync(_hit, token), RejectAsync(_deleted, token));
            foreach (var reply in await pipe)
                _ = await Assert.That(reply?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true).IsTrue().Because(reply ?? "<null>");
        }

        internal async Task VerifyValuesAsync(bool changed, CancellationToken token)
        {
            // Native GetMany fans out individual GETs. Repeat a key to check positions even when responses race.
            var pipe = ReadPipelineAsync(token);
            var values = await Task.WhenAll(ReadAsync(_hit, token), ReadAsync(_deleted, token), ReadAsync(_hit, token));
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
            _ = await Assert.That((replies[0], replies[1], replies[2], replies[3], replies[4]))
                            .IsEqualTo((expected, changed ? "$-1" : Original, ":1", changed ? ":0" : ":1", expected));
        }

        private Task<GetValueAsyncResponse> ReadAsync(string key, CancellationToken token)
        {
            var read = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
            var call = new ClusterDirectCall { Operation = BinaryOperation.GetValue, Hint = string.Equals(key, _hit, StringComparison.Ordinal) ? _hitHint : _deletedHint, PayloadMessage = read };
            return _native.ExchangeAsync(BinaryOperation.ClusterCall, call, GetValueAsyncResponse.Parser, null, token);
        }

        private Task<string?[]> ReadPipelineAsync(CancellationToken token) => _resp.SendPipelineAsync(
            [["GET", _hit], ["GET", _deleted], ["EXISTS", _hit], ["EXISTS", _deleted], ["GET", _hit]],
            token);

        private async Task RejectAsync(string key, CancellationToken token)
        {
            var refusal = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(ReadAsync(key, token), TimeSpan.FromSeconds(8), TimeProvider.System, token);
            _ = await Assert.That(refusal.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue();
        }

        private async Task VerifyFormerAsync(CancellationToken token)
        {
            // Explicit native stamps must fail. RESP uses the former leader as an ingress
            // and must forward both positive and negative reads to the published owner.
            var pipe = ReadPipelineAsync(token);
            await Task.WhenAll(RejectAsync(_hit, token), RejectAsync(_deleted, token));
            var replies = await pipe;
            _ = await Assert.That((replies[0], replies[1], replies[2], replies[3], replies[4])).IsEqualTo((Updated, "$-1", ":1", ":0", Updated));
        }
    }
}
