using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;
using static Squirix.Testing.ServerHosting.Support.NodeIntegrationTestBase;

namespace Squirix.Testing.ServerHosting.Cluster.Replication.Handoff;

internal static partial class CatalogHandoffHost
{
    internal static async Task AbortExpiryAsync(
        (ServerApplication App, Uri Address, ReplicaGroupCommitter Committer) owner,
        RangeRoute parent,
        Guid target,
        string liveKey,
        CacheWireClient client,
        Func<UpdateAsyncRequest, Task> probe,
        CancellationToken token)
    {
        var (app, address, committer) = owner;
        var metadata = new Authority(app, address, committer, committer.Tenure!.Term);
        var compare = await CursorHandoff.ReadCompareRequestAsync(client, liveKey, token);
        var id = await CursorHandoff.ReserveRangeAsync(metadata, parent, target, Guid.NewGuid(), null, null, token);
        await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Frozen, token);
        await probe(compare);
        var pending = app.Services.Require<CatalogHostState>().Current!;
        var change = RangeHandoffProof.Find(pending, id)!.Change;
        var abort = new RangeCatalogCommand(RangeCatalogAction.Abort, pending.Revision, change);
        var decided = await committer.CommitCatalogAsync(
            new CatalogLogCommand(CatalogLogCommand.RangeVersion, pending.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: abort),
            token);
        _ = await Assert.That(RangeHandoffProof.Find(decided, id)!.Aborted).IsTrue();
        await CursorHandoff.AdvanceToAsync(metadata, id, CursorHandoff.CursorCut.Released, token, true);
    }

    private static partial class CursorHandoff
    {
        internal static async Task IntervalsAsync((ServerApplication App, Uri Address)[] nodes, CursorHosts control, ReplicaNetworkFaults? election, CancellationToken token)
        {
            var metadata = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            var catalog = metadata.App.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
            var view = catalog.Current!;
            var parent = view.Ranges!.Routes[0];
            var keys = CursorKeys.For(in parent);
            var target = Other(view.Groups!, parent.Owner);
            var groups = (Source: parent.Owner.ToString("N"), Target: target.ToString("N"));
            var pair = await CreateRace.FindAsync(nodes, groups, null, token);
            await CreateRace.WaitForViewsAsync(pair, view.Revision, token);
            var (compare, large) = await PrepareIntervalsAsync(nodes, pair.Source, parent, keys, token);
            metadata = await ReservationLeaderAsync(nodes, view, (parent, target), keys, election, token);
            catalog = metadata.App.Services.Require<CatalogHostState>();

            var (plan, upper, first, middle) = await SealIntervalsAsync(metadata, catalog, pair, (parent, target), keys, token);
            using var source = CreateBinaryChannel(pair.Source.Address);
            await CatalogSourceAssertions.VerifyRefusedAsync(new CacheWireClient(source), compare.Key, token, compare);
            await CursorWire.VerifyFencedAsync(pair, parent.Epoch, [keys.NativeTail], null, token);
            await using var left = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(pair.Source.App), token);
            await using var right = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(pair.Target.App), token);
            await VerifyIntervalWritesAsync(left, right, keys, token);
            await ReadNativeAsync(pair.Target, keys.Prefix, "published", first.Attempt, token);
            await ReadNativeAsync(pair.Source, keys.RespTail, "available", Guid.Empty, token);
            await PutNativeAsync(pair.Target, keys.Prefix, "prefix-native", token);
            await PutNativeAsync(pair.Source, keys.RespTail, "suffix-native", token);
            await AdvanceToAsync(metadata, middle, CursorCut.Released, token);
            var tail = await ReserveRangeAsync(metadata, parent, target, plan, upper, null, token);
            var receiver = await TransferRunner.ResumeRangeAsync(nodes, null, tail, catalog.Current!.Revision, keys.RespTail, token);
            await VerifyIntervalValuesAsync(receiver, keys, compare, large, token);
            _ = await Assert.That(NativeRangeAuthority.TryResolve(catalog.Current, CursorWire.Cache, keys.Prefix, out var active)).IsTrue();
            var back = await ReserveRangeAsync(metadata, active.Parent, parent.Owner, Guid.NewGuid(), null, null, token);
            var home = await TransferRunner.ResumeRangeAsync(nodes, null, back, catalog.Current.Revision, keys.Prefix, token);
            await VerifyIntervalValuesAsync(home, keys, compare, large, token);
            var revision = catalog.Current.Revision;
            await control.RestartWithoutGenesisAsync(token);
            var restored = await FindLeaderAsync(nodes, groups.Source, null, token);
            await WaitForCatalogAsync(restored, revision, token);
            await VerifyIntervalValuesAsync(restored, keys, compare, large, token);
            var current = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            await CompetingDecision.RejectAsync(
                current,
                restored,
                new RangeTransferRecord(middle, default, RangeTransferStep.Freeze, default, 0, ReplicaTargetStageDigest.Empty),
                token);
        }

        internal static async Task<UpdateAsyncRequest> ReadCompareRequestAsync(CacheWireClient client, string key, CancellationToken token)
        {
            const string cache = "default";
            var read = await client.GetEntryAsync(new GetEntryAsyncRequest { CacheName = cache, Key = key }, cancellationToken: token);
            var expectedVersion = await Assert.That(read.EntryVersion).IsNotNull();
            return new UpdateAsyncRequest
            {
                CacheName = cache,
                Key = key,
                OperationId = RpcOperationIdentity.New(),
                Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "unexpected-version-write" } },
                ExpectedVersion = expectedVersion,
            };
        }

        private static async Task RejectUnobservedTermAsync(PublicBinaryChannel follower, ClusterDirectCall known, CancellationToken token)
        {
            var ahead = new ClusterDirectCall
            {
                Operation = known.Operation,
                Hint = known.Hint with { Term = known.Hint.Term + 1 },
                PayloadMessage = known.PayloadMessage,
            };
            var sent = follower.ExchangeAsync(BinaryOperation.ClusterCall, ahead, SetAsyncResponse.Parser, null, token);
            var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(sent, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((refused.StatusCode, refused.Message)).IsEqualTo((FrameStatus.Unavailable, ClusterNativeRedirect.RouteUnavailable));
        }

        private static async Task<Authority> ReservationLeaderAsync(
            (ServerApplication App, Uri Address)[] nodes,
            CatalogCheckpoint initial,
            (RangeRoute Parent, Guid Target) range,
            CursorKeys keys,
            ReplicaNetworkFaults? election,
            CancellationToken token)
        {
            if (election != null)
            {
                var incumbent = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
                await FullRestart.RangeRestart.ElectSuccessorAsync(nodes, incumbent, election, token);
            }

            // Data writes do not establish which node still leads the catalog.
            var leader = await FindLeaderAsync(nodes, CatalogLogCommand.GroupId, null, token);
            await WaitForCatalogAsync(leader, initial.Revision, token);
            var ready = State(leader);
            foreach (var key in new[] { keys.Prefix, keys.NativeTail, keys.RespTail })
            {
                _ = await Assert.That(NativeRangeAuthority.TryResolve(ready, CursorWire.Cache, key, out var route)).IsTrue();
                _ = await Assert.That(route.Parent).IsEqualTo(range.Parent);
            }

            foreach (var group in new[] { range.Parent.Owner, range.Target })
            {
                var configuration = RangeDecisionLedger.Configuration(initial, group);
                _ = await Assert.That(configuration).IsGreaterThan(0UL);
                _ = await Assert.That(RangeDecisionLedger.Configuration(ready, group)).IsEqualTo(configuration);
            }

            return leader;
        }

        private static async Task<(UpdateAsyncRequest Compare, string Large)> PrepareIntervalsAsync(
            (ServerApplication App, Uri Address)[] nodes,
            Authority source,
            RangeRoute parent,
            CursorKeys keys,
            CancellationToken token)
        {
            var followerIndex = Array.FindIndex(nodes, node => node.App != source.App);
            if (followerIndex < 0)
                throw new InvalidOperationException("The handoff requires a follower.");
            var follower = nodes[followerIndex];
            var compare = await VerifyDirectAsync(
                ((source.App, source.Address), follower),
                (keys.NativeTail, parent, CursorWire.DirectHint(source, "default", keys.NativeTail, parent.Epoch)),
                token);
            var large = new string('v', (HandoffFields.ImageChunkBytes * 2) + 17);
            await PutNativeAsync(source, keys.Prefix, "before", token);
            await PutNativeAsync(source, keys.NativeTail, large, token);
            await PutNativeAsync(source, keys.RespTail, "untouched", token);
            return (compare, large);
        }

        private static async Task<(Guid Plan, HandoffBoundary Upper, RangeTransferIdentity First, RangeTransferIdentity Middle)> SealIntervalsAsync(
            Authority metadata,
            CatalogHostState catalog,
            (Authority Source, Authority Target) pair,
            (RangeRoute Parent, Guid Target) range,
            CursorKeys keys,
            CancellationToken token)
        {
            var (parent, target) = range;
            var plan = Guid.NewGuid();
            var lower = HandoffBoundary.FromKey(CursorWire.Cache, Encoding.UTF8.GetBytes(keys.Prefix));
            var upper = HandoffBoundary.FromKey(CursorWire.Cache, Encoding.UTF8.GetBytes(keys.NativeTail));
            var first = await ReserveRangeAsync(metadata, parent, target, plan, null, lower, token);
            await AdvanceToAsync(metadata, first, CursorCut.Released, token);
            var middle = await ReserveRangeAsync(metadata, parent, target, plan, lower, upper, token);
            await CreateRace.WaitForViewsAsync(pair, catalog.Current!.Revision, token);
            await CompetingDecision.RejectAsync(
                metadata,
                pair.Source,
                new RangeTransferRecord(middle with { Through = null }, default, RangeTransferStep.Freeze, default, 0, ReplicaTargetStageDigest.Empty),
                token);
            await AdvanceToAsync(metadata, middle, CursorCut.Sealed, token);
            var seal = await RangeHandoffDriver.ReadLocalAsync(pair.Target.Committer, target, middle, token);
            _ = await Assert.That(seal!.Sequence).IsEqualTo(3);
            _ = await Assert.That(seal.Step).IsEqualTo(RangeTransferStep.Seal);
            return (plan, upper, first, middle);
        }

        private static async Task<UpdateAsyncRequest> VerifyDirectAsync(
            ((ServerApplication Host, Uri Endpoint) Serving, (ServerApplication Host, Uri Endpoint) Follower) hosts,
            (string Key, RangeRoute Range, ClusterDirectHint Hint) route,
            CancellationToken token)
        {
            var group = route.Range.Owner.ToString("N");
            var table = hosts.Serving.Host.Services.Require<IGroupLeaderTable>();
            _ = await Assert.That(table.HasLocalAuthority(group, out var term)).IsTrue();
            var followerLeaders = hosts.Follower.Host.Services.Require<IGroupLeaderTable>();
            await (followerLeaders, group, term).WaitUntilAsync(
                static state => state.followerLeaders.TryGetLeader(state.group, out var candidate) && candidate.Term == state.term,
                token);
            var hint = route.Hint;
            _ = await Assert.That(term).IsEqualTo(hint.Term);
            using var follower = CreateBinaryChannel(hosts.Follower.Endpoint);
            using var leader = CreateBinaryChannel(hosts.Serving.Endpoint);
            var write = CreateWrite(route.Key);
            var request = new ClusterDirectCall { Operation = BinaryOperation.SetEntry, Hint = hint, PayloadMessage = write };
            var forwarded = follower.ExchangeAsync(BinaryOperation.ClusterCall, request, SetAsyncResponse.Parser, null, token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(forwarded, TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((error.StatusCode, error.Message)).IsEqualTo((FrameStatus.FailedPrecondition, ClusterNativeRedirect.Detail));
            _ = await Assert.That(error.Error.Trailers.Count).IsEqualTo(1);
            var trailer = error.Error.Trailers[0];
            _ = await Assert.That(trailer.Key).IsEqualTo(ClusterNativeRedirect.Trailer);
            var redirect = ClusterNativeRedirect.Parser.ParseBorrowed(trailer.Binary);
            _ = await Assert.That((redirect.Hint.Range!.Hash, redirect.Hint, redirect.Address))
                            .IsEqualTo((RangePartitioner.Hash(route.Key), hint, hosts.Serving.Endpoint.AbsoluteUri));

            await RejectUnobservedTermAsync(follower, request, token);

            var readRequest = new GetValueAsyncRequest { CacheName = write.CacheName, Key = write.Key };
            var client = new CacheWireClient(leader);
            var missing = await client.GetValueAsync(readRequest, cancellationToken: token);
            _ = await Assert.That(missing.Found).IsFalse();
            _ = await leader.ExchangeAsync(BinaryOperation.ClusterCall, request, SetAsyncResponse.Parser, null, token);
            var read = await client.GetValueAsync(readRequest, cancellationToken: token);
            _ = await Assert.That(read.Value!.StringValue).IsEqualTo("catalog-ready");
            return await ReadCompareRequestAsync(client, route.Key, token);
        }

        private static async Task VerifyIntervalValuesAsync(Authority leader, CursorKeys keys, UpdateAsyncRequest compare, string large, CancellationToken token)
        {
            await ReadNativeAsync(leader, keys.Prefix, "prefix-native", Guid.Empty, token);
            await ReadNativeAsync(leader, keys.RespTail, "suffix-native", Guid.Empty, token);
            await VerifyValueAsync(leader.Address, compare.Key, "catalog-ready", token);
            await using var connection = await RespSocketProbe.ConnectAsync(CursorWire.RespEndpoint(leader.App), token);
            _ = await Assert.That(await connection.SendAsync(token, "GET", keys.Prefix)).IsEqualTo("prefix-native");
            _ = await Assert.That(await connection.SendAsync(token, "GET", keys.RespTail)).IsEqualTo("suffix-native");
            _ = await Assert.That((await connection.SendAsync(token, "GET", keys.NativeTail)).AsSpan().SequenceEqual(large)).IsTrue();
            _ = await Assert.That(await connection.SendAsync(token, "GET", keys.Missing)).IsEqualTo("$-1");
        }

        private static async Task VerifyIntervalWritesAsync(RespSocketProbe left, RespSocketProbe right, CursorKeys keys, CancellationToken token)
        {
            string[] delete = ["DEL", keys.Prefix, keys.RespTail];
            string[] readPrefix = ["GET", keys.Prefix];
            string[] readTail = ["GET", keys.RespTail];
            foreach (var connection in new[] { left, right })
            {
                _ = await Assert.That(await connection.SendAsync(token, delete)).StartsWith("-TRYAGAIN ", StringComparison.Ordinal);
                _ = await Assert.That(await connection.SendAsync(token, readPrefix)).IsEqualTo("before");
                _ = await Assert.That(await connection.SendAsync(token, readTail)).IsEqualTo("untouched");
            }

            _ = await Assert.That(await left.SendAsync(token, "SET", keys.Prefix, "published")).IsEqualTo("+OK");
            _ = await Assert.That(await right.SendAsync(token, "SET", keys.RespTail, "available")).IsEqualTo("+OK");
        }
    }
}
