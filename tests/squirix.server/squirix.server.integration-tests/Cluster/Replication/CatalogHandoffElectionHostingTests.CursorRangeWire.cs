using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private static partial class CursorHandoff
    {
        private static ClusterDirectHint Route(Authority leader, string key)
        {
            var state = State(leader);
            if (!NativeRangeAuthority.TryResolve(state, CursorWire.Cache, key, out var route) ||
                route.Placement.StorageId != leader.Committer.GroupId)
                throw new InvalidOperationException("The probe is not addressed to the published owner.");
            return route.Hint(state.ClusterId, leader.Term);
        }

        private static SetEntryAsyncRequest Write(string key, string value)
        {
            var request = CreateWrite(key);
            request.CacheName = CursorWire.Cache;
            request.Entry = new CacheEntryWire { Value = new CacheValue { BinaryValue = Encoding.UTF8.GetBytes(value) } };
            return request;
        }

        private static async Task PutNativeAsync(Authority leader, string key, string value, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(leader.Address);
            var hint = Route(leader, key);
            _ = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, Write(key, value), SetAsyncResponse.Parser, token);
        }

        private static async Task ReadNativeAsync(Authority leader, string key, string? value, Guid attempt, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(leader.Address);
            var hint = Route(leader, key);
            _ = await Assert.That(hint.Range!.Attempt).IsEqualTo(attempt);
            var request = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
            var result = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, request, GetValueAsyncResponse.Parser, token);
            _ = await Assert.That(result.Found).IsEqualTo(value != null);
            if (value != null)
                _ = await Assert.That(Encoding.UTF8.GetString(result.Value!.BinaryValue.Span)).IsEqualTo(value);
        }

        private static async Task ReadPrefixAsync(Authority leader, string key, Guid attempt, CancellationToken token)
        {
            await ReadNativeAsync(leader, key, PrefixValue, attempt, token);
            await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(leader.App), token);
            _ = await Assert.That(await redis.SendAsync(token, "GET", key)).IsEqualTo(PrefixValue);
        }

        private static async Task WriteTailAsync(Authority leader, CursorKeys keys, string native, string resp, CancellationToken token)
        {
            await PutNativeAsync(leader, keys.NativeTail, native, token);
            await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(leader.App), token);
            _ = await Assert.That(await redis.SendAsync(token, "SET", keys.RespTail, resp)).IsEqualTo("+OK");
            await ReadTailAsync(leader, keys, native, resp, token);
        }

        private static async Task ReadTailAsync(Authority leader, CursorKeys keys, string native, string resp, CancellationToken token)
        {
            await ReadNativeAsync(leader, keys.NativeTail, native, Guid.Empty, token);
            await ReadNativeAsync(leader, keys.Missing, null, Guid.Empty, token);
            await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(leader.App), token);
            _ = await Assert.That(await redis.SendAsync(token, "GET", keys.RespTail)).IsEqualTo(resp);
            _ = await Assert.That(await redis.SendAsync(token, "GET", keys.Missing)).IsEqualTo("$-1");
        }

        private static async Task ReadForwardedAsync(ServerApplication ingress, CursorKeys keys, CancellationToken token)
        {
            await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(ingress), token);
            await redis.WaitUntilValueAsync(
                async (client, stopping) =>
                {
                    var answer = await client.SendAsync(stopping, "GET", keys.NativeTail);
                    if (answer?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true)
                        return false;
                    _ = await Assert.That(answer).IsEqualTo(NativeAfter);
                    return true;
                },
                token);
            _ = await Assert.That(await redis.SendAsync(token, "GET", keys.RespTail)).IsEqualTo(RespAfter);
            _ = await Assert.That(await redis.SendAsync(token, "GET", keys.Missing)).IsEqualTo("$-1");
        }

        private static Task VerifyFencedAsync((Authority Source, Authority Target) pair, CursorState state, CancellationToken token) =>
            Task.WhenAll(RefuseNativeAsync(pair.Source, state, false, token), RefuseNativeAsync(pair.Target, state, true, token),
                RefuseRespAsync(pair.Source, state.Keys, token), RefuseRespAsync(pair.Target, state.Keys, token));

        private static async Task RefuseNativeAsync(Authority endpoint, CursorState state, bool target, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(endpoint.Address);
            var keys = state.Keys;
            var id = state.Tail;
            var probes = Proof(State(endpoint), id).Released == 0
                ? new[] { keys.NativeTail, keys.RespTail, keys.Missing }
                : new[] { keys.Prefix, keys.NativeTail, keys.RespTail, keys.Missing };
            foreach (var key in probes)
            {
                var hint = new ClusterDirectHint(endpoint.Committer.GroupId, id.Parent.Epoch, endpoint.Term, target)
                {
                    Range = new NativeRangeStamp(id.Cluster, id.Parent.Id, target ? id.TargetConfiguration : id.SourceConfiguration,
                        target ? id.Attempt : Guid.Empty, RangePartitioner.Hash(key)),
                };
                var get = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
                await RefusedAsync(CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token));
                await RefusedAsync(CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, Write(key, "forbidden"), SetAsyncResponse.Parser, token));
            }

            async Task RefusedAsync(Task operation)
            {
                var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(operation, TimeSpan.FromSeconds(10), TimeProvider.System, token);
                _ = await Assert.That(error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue().Because(error.Message);
            }
        }

        private static async Task RefuseRespAsync(Authority endpoint, CursorKeys keys, CancellationToken token)
        {
            await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(endpoint.App), token);
            foreach (var key in new[] { keys.NativeTail, keys.RespTail, keys.Missing })
            {
                var read = await redis.SendAsync(token, "GET", key);
                var write = await redis.SendAsync(token, "SET", key, "forbidden");
                _ = await Assert.That(read?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true).IsTrue().Because(read ?? "<miss>");
                _ = await Assert.That(write?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true).IsTrue().Because(write ?? "<miss>");
            }
        }
    }
}
