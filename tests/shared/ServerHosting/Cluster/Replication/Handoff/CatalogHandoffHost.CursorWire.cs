using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static class CursorWire
    {
        internal const string Cache = "resp";

        internal static ClusterDirectHint DirectHint(Authority endpoint, string cache, string key, ulong epoch)
        {
            var state = endpoint.App.Services.Require<CatalogHostState>().Current!;
            if (!NativeRangeAuthority.TryResolve(state, cache, key, out var owner))
                throw new InvalidOperationException("The client probe requires published range ownership.");

            var group = endpoint.Committer.GroupId;
            return string.Equals(owner.Placement.StorageId, group, StringComparison.Ordinal) && owner.Parent.Epoch == epoch
                ? owner.Hint(state.ClusterId, endpoint.Term)
                : ParticipantHint(state, endpoint, in owner, epoch);
        }

        internal static Task<T> ExchangeAsync<T>(
            PublicBinaryChannel channel,
            in ClusterDirectHint hint,
            BinaryOperation operation,
            WireMessage request,
            WireParser<T> parser,
            CancellationToken token)
            where T : WireMessage => channel.ExchangeAsync(
            BinaryOperation.ClusterCall,
            new ClusterDirectCall { Operation = operation, Hint = hint, PayloadMessage = request },
            parser,
            null,
            token);

        internal static async Task ReadAsync(
            Authority leader,
            ulong epoch,
            (string Native, string NativeValue, string Resp, string RespValue) keys,
            ClientHistory? history,
            CancellationToken token)
        {
            await VerifyNativeValueAsync(leader, epoch, keys.Native, keys.NativeValue, false, history, token);
            await using var redis = await RespSocketProbe.ConnectAsync(RespEndpoint(leader.App), token);
            var resp = history?.Begin(leader, epoch, "RESP", "GET", keys.Resp);
            var reply = await redis.SendAsync(token, "GET", keys.Resp);
            resp?.Complete(reply == null ? "miss" : "value", reply);
            _ = await Assert.That(reply).IsEqualTo(keys.RespValue);
        }

        internal static Uri RespEndpoint(ServerApplication app) => app.Services.Require<NativeClientService>().RespUri!;

        internal static Task VerifyFencedAsync((Authority Source, Authority Target) pair, ulong epoch, string[] keys, ClientHistory? history, CancellationToken token) =>
            Task.WhenAll(
                VerifyRefusedAsync(pair.Source, epoch, keys, false, history, token),
                VerifyRefusedAsync(pair.Target, epoch, keys, true, history, token),
                VerifyRespRefusedAsync(pair.Source.App, keys, (history, pair.Source, epoch), token),
                VerifyRespRefusedAsync(pair.Target.App, keys, (history, pair.Target, epoch), token));

        internal static async Task VerifyNativeRefusalAsync<T>(
            PublicBinaryChannel channel,
            ClusterDirectHint hint,
            BinaryOperation operation,
            WireMessage request,
            WireParser<T> parser,
            ClientHistory.Call? call,
            CancellationToken token)
            where T : WireMessage
        {
            try
            {
                _ = await ExchangeAsync(channel, in hint, operation, request, parser, token);
            }
            catch (ServerCallException error) when (PublicBinaryChannel.IsExplicitRefusal(error))
            {
                call?.Complete("refused", error.StatusCode == FrameStatus.Unavailable ? nameof(FrameStatus.Unavailable) : nameof(FrameStatus.FailedPrecondition));
                return;
            }

            throw new InvalidOperationException($"The frozen Native route served {operation}.");
        }

        internal static async Task VerifyRefusedAsync(Authority endpoint, ulong epoch, string[] keys, bool asking, ClientHistory? history, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(endpoint.Address);
            foreach (var key in keys)
            {
                var hint = DirectHint(endpoint, Cache, key, epoch);
                _ = await Assert.That(hint.Asking).IsEqualTo(asking);
                var get = new GetValueAsyncRequest { CacheName = Cache, Key = key };
                await VerifyNativeRefusalAsync(
                    channel,
                    hint,
                    BinaryOperation.GetValue,
                    get,
                    GetValueAsyncResponse.Parser,
                    history?.Begin(endpoint, epoch, "Native", "GET", key),
                    token);
                await VerifyNativeRefusalAsync(
                    channel,
                    hint,
                    BinaryOperation.SetEntry,
                    CreateRespWrite(key),
                    SetAsyncResponse.Parser,
                    history?.Begin(endpoint, epoch, "Native", "SET", key),
                    token);
            }
        }

        internal static async Task VerifyRespRefusedAsync(
            ServerApplication app,
            string[] keys,
            (ClientHistory? History, Authority Leader, ulong Epoch) trace,
            CancellationToken token)
        {
            await using var endpoint = await RespSocketProbe.ConnectAsync(RespEndpoint(app), token);
            var read = new[] { "GET", string.Empty };
            var write = new[] { "SET", string.Empty, "forbidden-at-barrier" };
            foreach (var key in keys)
            {
                read[1] = key;
                write[1] = key;
                await VerifyRespRefusalAsync(trace.History?.Begin(trace.Leader, trace.Epoch, "RESP", "GET", key), endpoint.SendAsync(token, read));
                await VerifyRespRefusalAsync(trace.History?.Begin(trace.Leader, trace.Epoch, "RESP", "SET", key), endpoint.SendAsync(token, write));
            }
        }

        internal static async Task WriteAsync(
            Authority leader,
            ulong epoch,
            (string Native, string NativeValue, string Resp, string RespValue) keys,
            ClientHistory? history,
            CancellationToken token)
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
            var hint = DirectHint(leader, Cache, key, epoch);
            _ = await ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, request, SetAsyncResponse.Parser, token);
        }

        private static SetEntryAsyncRequest CreateRespWrite(string key)
        {
            var write = CreateWrite(key);
            write.CacheName = Cache;
            return write;
        }

        private static ClusterDirectHint ParticipantHint(CatalogCheckpoint state, Authority endpoint, in NativeRangeAuthority owner, ulong epoch)
        {
            var group = endpoint.Committer.GroupId;

            // Probe the actual pending target or retired source, not a malformed stamp.
            var id = Guid.ParseExact(group, "N");
            var decisions = state.Ranges!.Metadata.Decisions;
            for (var i = decisions.Length - 1; i >= 0; i--)
            {
                var change = decisions[i].Change;
                if (!change.IsTransfer || decisions[i].Aborted)
                    continue;
                var parent = change.Parents[0];
                if (parent.Epoch != epoch || owner.Hash < parent.Start || owner.Hash >= parent.End)
                    continue;
                var target = change.Successors[0].Owner == id;
                if (!target && parent.Owner != id)
                    continue;
                return new ClusterDirectHint(group, epoch, endpoint.Term, target)
                {
                    Range = new NativeRangeStamp(
                        state.ClusterId,
                        parent.Id,
                        target ? change.TargetConfiguration : change.SourceConfiguration,
                        target ? change.Attempt : Guid.Empty,
                        owner.Hash),
                };
            }

            // A competing create can run before reservation. Only the assigned group may serve it.
            return new ClusterDirectHint(group, epoch, endpoint.Term)
            {
                Range = new NativeRangeStamp(state.ClusterId, owner.Parent.Id, RangeDecisionLedger.Configuration(state, id), Guid.Empty, owner.Hash),
            };
        }

        private static async Task VerifyNativeValueAsync(Authority endpoint, ulong epoch, string key, string expected, bool asking, ClientHistory? history, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(endpoint.Address);
            var hint = DirectHint(endpoint, Cache, key, epoch);
            _ = await Assert.That(hint.Asking).IsEqualTo(asking);
            var get = new GetValueAsyncRequest { CacheName = Cache, Key = key };
            var call = history?.Begin(endpoint, epoch, "Native", "GET", key);
            var answer = await ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token);
            var actual = answer.Found ? Encoding.UTF8.GetString(answer.Value!.BinaryValue.Span) : null;
            call?.Complete(answer.Found ? "value" : "miss", actual);
            _ = await Assert.That(actual).IsEqualTo(expected);
        }

        private static async Task VerifyRespRefusalAsync(ClientHistory.Call? call, Task<string?> attempt)
        {
            var reply = await attempt;
            _ = await Assert.That(reply?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true).IsTrue().Because(reply ?? "<null>");
            call?.Complete("refused", reply);
        }
    }
}
