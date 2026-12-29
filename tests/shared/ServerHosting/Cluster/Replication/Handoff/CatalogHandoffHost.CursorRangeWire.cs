using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    private static partial class CursorHandoff
    {
        private static async Task PutNativeAsync(Authority leader, string key, string value, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(leader.Address);
            var hint = Route(leader, key);
            _ = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, Write(key, value), SetAsyncResponse.Parser, token);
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

        private static string DescribeAuthority(Authority leader)
        {
            var catalog = leader.App.Services.Require<CatalogHostState>();
            var view = catalog.Current;
            var node = $"{catalog.LocalNodeId} catalog={view?.Revision} ranges={view?.Ranges?.Revision}";
            var registry = leader.App.Services.Require<ReplicaGroupRegistry>();
            if (!registry.TryGetState(leader.Committer.GroupId, out var election))
                return $"{node} group not open";

            var (role, authority, contact, observed) = election.ObserveStatus();
            var route = election.ReadRoute();
            return $"{node} role={role} term={route.Term} observed={observed} authority={authority} contact={contact} knownLeader={route.Known.NodeId}@{route.Known.Term}";
        }

        private static string DescribeHint(in ClusterDirectHint hint)
        {
            var stamp = hint.Range;
            return $"group={hint.GroupId} term={hint.Term} epoch={hint.Epoch} asking={hint.Asking} range={stamp?.RangeId} attempt={stamp?.Attempt} " +
                   $"configuration={stamp?.Configuration} cluster={stamp?.Cluster} hash={stamp?.Hash} clear={stamp?.ClearRevision}";
        }

        private static string DescribeRedirect(ServerCallException error, in ClusterDirectHint sent, Uri address)
        {
            for (var index = 0; index < error.Error.Trailers.Count; index++)
            {
                var trailer = error.Error.Trailers[index];
                if (!string.Equals(trailer.Key, ClusterNativeRedirect.Trailer, StringComparison.Ordinal))
                    continue;

                try
                {
                    var redirect = ClusterNativeRedirect.Parser.ParseBorrowed(trailer.Binary);
                    var next = redirect.Hint;
                    var sameGroup = string.Equals(sent.GroupId, next.GroupId, StringComparison.Ordinal);
                    var sameEndpoint = string.Equals(address.AbsoluteUri, redirect.Address, StringComparison.Ordinal);
                    var sameRoute = sent with { Term = next.Term } == next;
                    return $"sameGroup={sameGroup} sameEndpoint={sameEndpoint} sameRouteExcludingTerm={sameRoute} higherTermInGroup={sameGroup && next.Term > sent.Term}" +
                           $"{Environment.NewLine}redirect: {redirect.Address} {DescribeHint(in next)}";
                }
                catch (Exception failure) when (failure is InvalidDataException or EndOfStreamException or ArgumentException or OverflowException)
                {
                    return $"invalid redirect trailer: {failure.Message}";
                }
            }

            return "missing redirect trailer";
        }

        private static async Task ReadNativeAsync(Authority leader, string key, string? value, Guid attempt, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(leader.Address);
            var hint = Route(leader, key);
            _ = await Assert.That(hint.Range!.Attempt).IsEqualTo(attempt);
            var request = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
            var before = DescribeAuthority(leader);
            GetValueAsyncResponse result;
            try
            {
                result = await CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, request, GetValueAsyncResponse.Parser, token);
            }
            catch (ServerCallException error) when (error.StatusCode == FrameStatus.FailedPrecondition && string.Equals(error.Message, ClusterNativeRedirect.Detail, StringComparison.Ordinal))
            {
                var after = DescribeAuthority(leader);
                var redirect = DescribeRedirect(error, in hint, leader.Address);
                throw new InvalidOperationException(
                    $"{error.Message} GET key={key} {redirect}{Environment.NewLine}sent: {leader.Address} {DescribeHint(in hint)}{Environment.NewLine}" +
                    $"before: {before}{Environment.NewLine}after: {after}",
                    error);
            }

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

        private static async Task ReadTailAsync(Authority leader, CursorKeys keys, string native, string resp, CancellationToken token)
        {
            await ReadNativeAsync(leader, keys.NativeTail, native, Guid.Empty, token);
            await ReadNativeAsync(leader, keys.Missing, null, Guid.Empty, token);
            await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(leader.App), token);
            _ = await Assert.That(await redis.SendAsync(token, "GET", keys.RespTail)).IsEqualTo(resp);
            _ = await Assert.That(await redis.SendAsync(token, "GET", keys.Missing)).IsEqualTo("$-1");
        }

        private static async Task RefuseNativeAsync(Authority endpoint, CursorState state, bool target, CancellationToken token)
        {
            using var channel = CreateBinaryChannel(endpoint.Address);
            var keys = state.Keys;
            var id = state.Tail;
            string[] probes = Proof(State(endpoint), id).Released == 0
                ? [keys.NativeTail, keys.RespTail, keys.Missing]
                : [keys.Prefix, keys.NativeTail, keys.RespTail, keys.Missing];
            foreach (var key in probes)
            {
                var hint = new ClusterDirectHint(endpoint.Committer.GroupId, id.Parent.Epoch, endpoint.Term, target)
                {
                    Range = new NativeRangeStamp(
                        id.Cluster,
                        id.Parent.Id,
                        target ? id.TargetConfiguration : id.SourceConfiguration,
                        target ? id.Attempt : Guid.Empty,
                        RangePartitioner.Hash(key)),
                };
                var get = new GetValueAsyncRequest { CacheName = CursorWire.Cache, Key = key };
                await VerifyRefusalAsync(CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.GetValue, get, GetValueAsyncResponse.Parser, token));
                await VerifyRefusalAsync(CursorWire.ExchangeAsync(channel, in hint, BinaryOperation.SetEntry, Write(key, "forbidden"), SetAsyncResponse.Parser, token));
            }

            return;

            async Task VerifyRefusalAsync(Task operation)
            {
                var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(operation, TimeSpan.FromSeconds(10), TimeProvider.System, token);
                _ = await Assert.That(error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition).IsTrue().Because(error.Message);
            }
        }

        private static async Task RefuseRespAsync(Authority endpoint, CursorKeys keys, CancellationToken token)
        {
            await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(endpoint.App), token);
            string[] get = ["GET", string.Empty];
            string[] set = ["SET", string.Empty, "forbidden"];
            foreach (var key in new[] { keys.NativeTail, keys.RespTail, keys.Missing })
            {
                get[1] = key;
                set[1] = key;
                var read = await redis.SendAsync(token, get);
                var write = await redis.SendAsync(token, set);
                _ = await Assert.That(read?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true).IsTrue().Because(read ?? "<miss>");
                _ = await Assert.That(write?.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) == true).IsTrue().Because(write ?? "<miss>");
            }
        }

        private static ClusterDirectHint Route(Authority leader, string key)
        {
            var state = State(leader);
            var invalid = !NativeRangeAuthority.TryResolve(state, CursorWire.Cache, key, out var route) || !string.Equals(
                route.Placement.StorageId,
                leader.Committer.GroupId,
                StringComparison.Ordinal);
            return invalid ? throw new InvalidOperationException("The probe is not addressed to the published owner.") : route.Hint(state.ClusterId, leader.Term);
        }

        private static Task VerifyFencedAsync((Authority Source, Authority Target) pair, CursorState state, CancellationToken token) => Task.WhenAll(
            RefuseNativeAsync(pair.Source, state, false, token),
            RefuseNativeAsync(pair.Target, state, true, token),
            RefuseRespAsync(pair.Source, state.Keys, token),
            RefuseRespAsync(pair.Target, state.Keys, token));

        private static SetEntryAsyncRequest Write(string key, string value)
        {
            var request = CreateWrite(key);
            request.CacheName = CursorWire.Cache;
            request.Entry = new CacheEntryWire { Value = new CacheValue { BinaryValue = Encoding.UTF8.GetBytes(value) } };
            return request;
        }

        private static async Task WriteTailAsync(Authority leader, CursorKeys keys, string native, string resp, CancellationToken token)
        {
            await PutNativeAsync(leader, keys.NativeTail, native, token);
            await using var redis = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(leader.App), token);
            _ = await Assert.That(await redis.SendAsync(token, "SET", keys.RespTail, resp)).IsEqualTo("+OK");
            await ReadTailAsync(leader, keys, native, resp, token);
        }
    }
}
