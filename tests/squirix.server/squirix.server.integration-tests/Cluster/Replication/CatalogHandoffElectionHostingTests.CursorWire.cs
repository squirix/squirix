using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.ProtocolModel;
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

        internal static async Task FreezeBothAsync(
            Authority metadata, CursorHandoff.PendingBatch held, CursorHandoff.PendingBatch moving, SlotRangeTrace model, CancellationToken token)
        {
            // Both independently addressed freeze RPCs are in flight before either is awaited.
            var freezes = await Task.WhenAll(
                SendPeerAsync(metadata, held, HandoffPeerStep.Freeze, token),
                SendPeerAsync(metadata, moving, HandoffPeerStep.Freeze, token));
            _ = await Assert.That(freezes[0].Position).IsNotNull();
            _ = await Assert.That(freezes[1].Position).IsNotNull();
            _ = await Assert.That(freezes[0].Position).IsNotEqualTo(freezes[1].Position);
            await Console.Out.WriteLineAsync($"parallel-freezes heldSlot={held.Intent.Slot} heldClaim={held.Intent.ClaimIndex} heldAttempt={held.Intent.AttemptIndex} heldFreeze={freezes[0].Position} movingSlot={moving.Intent.Slot} movingClaim={moving.Intent.ClaimIndex} movingAttempt={moving.Intent.AttemptIndex} movingFreeze={freezes[1].Position}".AsMemory(), token);
            _ = await Assert.That(model.Freeze(held.Intent.Slot, held.Intent.AttemptIndex)).IsTrue();
            _ = await Assert.That(model.Freeze(moving.Intent.Slot, moving.Intent.AttemptIndex)).IsTrue();
        }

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
            Authority leader, ulong epoch, (string Native, string NativeValue, string Resp, string RespValue) keys, ClientHistory? history, CancellationToken token)
        {
            var native = history?.Begin(leader, epoch, "Native", "SET", keys.Native);
            await WriteNativeAsync(leader, epoch, keys.Native, keys.NativeValue, token);
            native?.Complete("ack", keys.NativeValue);
            await using var redis = await RespSocketProbe.ConnectAsync(RespEndpoint(leader.App), token);
            var resp = history?.Begin(leader, epoch, "RESP", "SET", keys.Resp);
            var reply = await redis.SendAsync(token, "SET", keys.Resp, keys.RespValue);
            resp?.Complete(string.Equals(reply, "+OK", StringComparison.Ordinal) ? "ack" : "error", keys.RespValue);
            _ = await Assert.That(reply).IsEqualTo("+OK");
            await ReadAsync(leader, epoch, keys, history, token);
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
            Authority leader, ulong epoch, (string Native, string NativeValue, string Resp, string RespValue) keys, ClientHistory? history, CancellationToken token)
        {
            await VerifyNativeValueAsync(leader, epoch, keys.Native, keys.NativeValue, false, history, token);
            await using var redis = await RespSocketProbe.ConnectAsync(RespEndpoint(leader.App), token);
            var resp = history?.Begin(leader, epoch, "RESP", "GET", keys.Resp);
            var reply = await redis.SendAsync(token, "GET", keys.Resp);
            resp?.Complete(reply == null ? "miss" : "value", reply);
            _ = await Assert.That(reply).IsEqualTo(keys.RespValue);
        }

        internal static async Task ReadPrefixAsync(Authority target, ulong epoch, string key, string value, bool asking, CancellationToken token)
        {
            await VerifyNativeValueAsync(target, epoch, key, value, asking, null, token);
            await using var redis = await RespSocketProbe.ConnectAsync(RespEndpoint(target.App), token);
            if (asking)
                _ = await Assert.That(await redis.SendAsync(token, "ASKING")).IsEqualTo("+OK");

            _ = await Assert.That(await redis.SendAsync(token, "GET", key)).IsEqualTo(value);
        }

        internal static Task VerifyFencedAsync((Authority Source, Authority Target) pair, ulong epoch, string[] keys, ClientHistory? history, CancellationToken token) =>
            Task.WhenAll(
                VerifyRefusedAsync(pair.Source, epoch, keys, false, history, token),
                VerifyRefusedAsync(pair.Target, epoch, keys, true, history, token),
                VerifyRespRefusedAsync(pair.Source.App, keys, false, (history, pair.Source, epoch), token),
                VerifyRespRefusedAsync(pair.Target.App, keys, true, (history, pair.Target, epoch), token));

        internal static async Task VerifyRefusedAsync(Authority endpoint, ulong epoch, string[] keys, bool asking, ClientHistory? history, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(endpoint.Address);
            var hint = new ClusterDirectHint(endpoint.Committer.GroupId, epoch, endpoint.Term) { Asking = asking };
            foreach (var key in keys)
            {
                var get = new GetValueAsyncRequest { CacheName = Cache, Key = key };
                await VerifyNativeRefusalAsync(channel, hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, history?.Begin(endpoint, epoch, "Native", "GET", key), token);
                await VerifyNativeRefusalAsync(channel, hint, BinaryOperation.SetEntry, CreateRespWrite(key), SetAsyncResponse.Parser, history?.Begin(endpoint, epoch, "Native", "SET", key), token);
            }
        }

        internal static async Task VerifyRespRefusedAsync(ServerApplication app, string[] keys, bool asking, (ClientHistory? History, Authority Leader, ulong Epoch) trace, CancellationToken token)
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

                await VerifyRespRefusalAsync(trace.History?.Begin(trace.Leader, trace.Epoch, "RESP", "GET", key), endpoint.SendAsync(token, read));
                if (asking)
                    _ = await Assert.That(await endpoint.SendAsync(token, allow)).IsEqualTo("+OK");

                await VerifyRespRefusalAsync(trace.History?.Begin(trace.Leader, trace.Epoch, "RESP", "SET", key), endpoint.SendAsync(token, write));
            }
        }

        internal static Uri RespEndpoint(ServerApplication app) => app.Services.Require<NativeClientService>().RespUri!;

        internal static Task<T> ExchangeAsync<T>(
            PublicBinaryChannel channel, in ClusterDirectHint hint, BinaryOperation operation, WireMessage request, WireParser<T> parser, CancellationToken token)
            where T : WireMessage =>
            channel.ExchangeAsync(BinaryOperation.ClusterCall, new ClusterDirectCall { Operation = operation, Hint = hint, PayloadMessage = request }, parser, null, token);

        private static async Task VerifyNativeValueAsync(Authority endpoint, ulong epoch, string key, string expected, bool asking, ClientHistory? history, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(endpoint.Address);
            var hint = new ClusterDirectHint(endpoint.Committer.GroupId, epoch, endpoint.Term) { Asking = asking };
            var get = new GetValueAsyncRequest { CacheName = Cache, Key = key };
            var call = history?.Begin(endpoint, epoch, "Native", "GET", key);
            var answer = await ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
            var actual = answer.Found ? Encoding.UTF8.GetString(answer.Value!.BinaryValue.Span) : null;
            call?.Complete(answer.Found ? "value" : "miss", actual);
            _ = await Assert.That(actual).IsEqualTo(expected);
        }

        private static async Task VerifyNativeRefusalAsync<T>(
            PublicBinaryChannel channel, ClusterDirectHint hint, BinaryOperation operation, WireMessage request, WireParser<T> parser, ClientHistory.Call? call, CancellationToken token)
            where T : WireMessage
        {
            try
            {
                _ = await ExchangeAsync(channel, in hint, operation, request, parser, token);
            }
            catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
            {
                call?.Complete("refused", error.StatusCode == FrameStatus.Unavailable ? nameof(FrameStatus.Unavailable) : nameof(FrameStatus.FailedPrecondition));
                return;
            }

            throw new InvalidOperationException($"The frozen Native route served {operation}.");
        }

        private static async Task VerifyRespRefusalAsync(ClientHistory.Call? call, Task<string?> attempt)
        {
            var reply = await attempt;
            _ = await Assert.That(reply?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true ||
                                  reply?.StartsWith("-MOVED ", StringComparison.Ordinal) == true ||
                                  reply?.StartsWith("-ASK ", StringComparison.Ordinal) == true).IsTrue().Because(reply ?? "<null>");
            call?.Complete("refused", reply);
        }

        private static SetEntryAsyncRequest CreateRespWrite(string key)
        {
            var write = CreateWrite(key);
            write.CacheName = Cache;
            return write;
        }
    }
}
