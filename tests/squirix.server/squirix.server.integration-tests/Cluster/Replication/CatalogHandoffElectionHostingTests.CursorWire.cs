using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Cluster.Replication.CatalogElectionHostingTests;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class CatalogHandoffElectionHostingTests
{
    private static class CursorWire
    {
        internal const string Cache = "resp";

        internal static async Task<HandoffPeerReceipt> SendPeerAsync(
            Authority metadata,
            CursorHandoff.PendingBatch batch,
            HandoffPeerStep step,
            CancellationToken token,
            HandoffLogPosition? freeze = null,
            HandoffPeerReceipt? source = null,
            ReadOnlyMemory<byte> bytes = default)
        {
            var seal = step == HandoffPeerStep.SealTarget;
            var request = new HandoffPeerRequest
            {
                Cluster = batch.View.ClusterId,
                Intent = batch.Intent,
                Step = step,
                Freeze = freeze ?? source?.Freeze,
                Ready = step == HandoffPeerStep.ReadChunk ? source?.Ready : null,
                Sequence = seal ? source!.Chunks : 0,
                Digest = seal ? source!.Digest : null,
                Bytes = bytes,
            };
            var peer = ConnectParticipants(metadata.App.Services);
            HandoffPeerReceipt? result = null;
            await peer.WaitUntilValueAsync(
                async (client, stopping) =>
                {
                    result = await client.SendAsync(batch.View.Groups!, request, stopping);
                    return result != null;
                },
                TimeSpan.FromSeconds(20),
                token);
            return result!;
        }

        internal static Task<HandoffPeerReceipt?> ReplayActivationAsync(
            Authority metadata, Authority currentTarget, CursorHandoff.PrefixState prefix, ulong decision, CancellationToken token)
        {
            var proof = prefix.Proof.Decision!;
            var request = new HandoffPeerRequest
            {
                Cluster = prefix.Pending.View.ClusterId,
                Intent = prefix.Pending.Intent,
                Step = HandoffPeerStep.Activate,
                Freeze = proof.Freeze,
                Ready = proof.Ready,
                Digest = proof.ManifestDigest,
                Sequence = 1,
                Decision = decision,
            };
            var sender = metadata.App.Services.Require<CatalogHostState>().LocalNodeId;
            var target = currentTarget.App.Services.Require<IHandoffPeerHandler>();
            return target.ExecuteAsync(sender, request, token);
        }

        internal static async Task WriteAsync(
            Authority leader, ulong epoch, (string Native, string NativeValue, string Resp, string RespValue) keys, CancellationToken token)
        {
            await WriteNativeAsync(leader, epoch, keys.Native, keys.NativeValue, token);
            await using var redis = await RespSocketProbe.ConnectAsync(RespEndpoint(leader.App), token);
            _ = await Assert.That(await redis.SendAsync(token, "SET", keys.Resp, keys.RespValue)).IsEqualTo("+OK");
            await ReadAsync(leader, epoch, keys, token);
        }

        internal static async Task WriteNativeAsync(Authority leader, ulong epoch, string key, string value, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(leader.Address);
            var request = CreateRespWrite(key);
            request.Entry = new CacheEntryWire { Value = new CacheValue { BinaryValue = Encoding.UTF8.GetBytes(value) } };
            var hint = new ClusterDirectHint(leader.Committer.GroupId, epoch, leader.Term);
            _ = await ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, request, SetAsyncResponse.Parser, token);
        }

        internal static async Task ReadAsync(
            Authority leader, ulong epoch, (string Native, string NativeValue, string Resp, string RespValue) keys, CancellationToken token)
        {
            await VerifyNativeValueAsync(leader, epoch, keys.Native, keys.NativeValue, false, token);
            await using var redis = await RespSocketProbe.ConnectAsync(RespEndpoint(leader.App), token);
            _ = await Assert.That(await redis.SendAsync(token, "GET", keys.Resp)).IsEqualTo(keys.RespValue);
        }

        internal static async Task ReadPrefixAsync(Authority target, ulong epoch, string key, string value, bool asking, CancellationToken token)
        {
            await VerifyNativeValueAsync(target, epoch, key, value, asking, token);
            await using var redis = await RespSocketProbe.ConnectAsync(RespEndpoint(target.App), token);
            if (asking)
                _ = await Assert.That(await redis.SendAsync(token, "ASKING")).IsEqualTo("+OK");

            _ = await Assert.That(await redis.SendAsync(token, "GET", key)).IsEqualTo(value);
        }

        internal static Task VerifyFencedAsync((Authority Source, Authority Target) pair, ulong epoch, string[] keys, CancellationToken token) =>
            Task.WhenAll(
                VerifyRefusedAsync(pair.Source, epoch, keys, false, token),
                VerifyRefusedAsync(pair.Target, epoch, keys, true, token),
                VerifyRespRefusedAsync(pair.Source.App, keys, false, token),
                VerifyRespRefusedAsync(pair.Target.App, keys, true, token));

        internal static async Task VerifyRefusedAsync(Authority endpoint, ulong epoch, string[] keys, bool asking, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(endpoint.Address);
            var hint = new ClusterDirectHint(endpoint.Committer.GroupId, epoch, endpoint.Term) { Asking = asking };
            foreach (var key in keys)
            {
                var get = new GetValueAsyncRequest { CacheName = Cache, Key = key };
                await VerifyNativeRefusalAsync(channel, hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
                await VerifyNativeRefusalAsync(channel, hint, BinaryOperation.SetEntry, CreateRespWrite(key), SetAsyncResponse.Parser, token);
            }
        }

        internal static async Task VerifyRespRefusedAsync(ServerApplication app, string[] keys, bool asking, CancellationToken token)
        {
            await using var endpoint = await RespSocketProbe.ConnectAsync(RespEndpoint(app), token);
            var read = new[] { "GET", string.Empty };
            var write = new[] { "SET", string.Empty, "forbidden-at-barrier" };
            string[] allow = ["ASKING"];
            foreach (var key in keys)
            {
                read[1] = key;
                write[1] = key;
                if (asking)
                    _ = await Assert.That(await endpoint.SendAsync(token, allow)).IsEqualTo("+OK");

                await VerifyRespRefusalAsync(endpoint.SendAsync(token, read));
                if (asking)
                    _ = await Assert.That(await endpoint.SendAsync(token, allow)).IsEqualTo("+OK");

                await VerifyRespRefusalAsync(endpoint.SendAsync(token, write));
            }
        }

        private static async Task VerifyNativeValueAsync(Authority endpoint, ulong epoch, string key, string expected, bool asking, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(endpoint.Address);
            var hint = new ClusterDirectHint(endpoint.Committer.GroupId, epoch, endpoint.Term) { Asking = asking };
            var get = new GetValueAsyncRequest { CacheName = Cache, Key = key };
            var answer = await ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
            _ = await Assert.That(answer.Found).IsTrue();
            _ = await Assert.That(Encoding.UTF8.GetString(answer.Value!.BinaryValue.Span)).IsEqualTo(expected);
        }

        private static Task<T> ExchangeAsync<T>(
            PublicBinaryChannel channel, in ClusterDirectHint hint, BinaryOperation operation, WireMessage request, WireParser<T> parser, CancellationToken token)
            where T : WireMessage =>
            channel.ExchangeAsync(BinaryOperation.ClusterCall, new ClusterDirectCall { Operation = operation, Hint = hint, PayloadMessage = request }, parser, null, token);

        private static async Task VerifyNativeRefusalAsync<T>(
            PublicBinaryChannel channel, ClusterDirectHint hint, BinaryOperation operation, WireMessage request, WireParser<T> parser, CancellationToken token)
            where T : WireMessage
        {
            try
            {
                _ = await ExchangeAsync(channel, in hint, operation, request, parser, token);
            }
            catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
            {
                return;
            }

            throw new InvalidOperationException($"The frozen Native route served {operation}.");
        }

        private static async Task VerifyRespRefusalAsync(Task<string?> attempt)
        {
            var reply = await attempt;
            _ = await Assert.That(reply?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true ||
                                  reply?.StartsWith("-MOVED ", StringComparison.Ordinal) == true ||
                                  reply?.StartsWith("-ASK ", StringComparison.Ordinal) == true).IsTrue().Because(reply ?? "<null>");
        }

        private static SetEntryAsyncRequest CreateRespWrite(string key)
        {
            var write = CreateWrite(key);
            write.CacheName = Cache;
            return write;
        }

        private static Uri RespEndpoint(ServerApplication app) => app.Services.Require<NativeClientService>().RespUri!;
    }
}
