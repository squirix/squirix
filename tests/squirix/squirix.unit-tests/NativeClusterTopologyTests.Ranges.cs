using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.TestKit;
using Squirix.Transport;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

public sealed partial class NativeClusterTopologyTests
{
    /// <summary>A transient read barrier must not probe every voter. A persistent refusal still discovers the next term.</summary>
    /// <param name="refusals">Number of refused reads on the first leader.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    public async Task BatchRetriesReadFenceBeforeDiscovery(int refusals, CancellationToken token)
    {
        var before = DescribeRange();
        var after = DescribeRange();
        after.Groups[0].LeaderNodeId = "n2";
        after.Groups[0].LeaderTerm++;
        var probes = 0;
        var reads = new List<(string Key, ulong Term)>();
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create((_, _, _, _) => Task.FromResult<WireMessage>(before), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        await using var client = new NativeClusterClient(pool, fallback, null, null)
        {
            EndpointFactory = uri => new BinaryCacheClient(
                uri,
                null,
                null,
                (_, request, _, options) =>
                {
                    if (request is ClusterTopologyRequest)
                    {
                        probes++;
                        return Task.FromResult<WireMessage>(refusals == 1 ? before : after);
                    }

                    if (request is not GetValueAsyncRequest { Key: var key })
                        throw new InvalidOperationException("Expected a point read.");

                    reads.Add((key, options.Direct!.Value.Term));
                    return ReadReplyAsync(key, reads.Count <= refusals);
                }),
        };
        var cache = new RemoteCache<string>("default", fallback, pool, RemoteClientSessionFactory.CreateSerializer(), client);
        var batch = await cache.GetManyAsync(["moving", "deleted", "moving"], token);
        _ = await Assert.That(probes).IsEqualTo(refusals - 1);
        _ = await Assert.That(reads.Count).IsEqualTo(3 + refusals);
        _ = await Assert.That(reads[1]).IsEqualTo(("moving", 4UL));
        _ = await Assert.That(reads[^1]).IsEqualTo(("moving", refusals == 1 ? 4UL : 5UL));
        _ = await Assert.That(batch.Count).IsEqualTo(3);
        foreach (var item in batch)
            _ = await Assert.That(item.Succeeded).IsTrue();
        _ = await Assert.That(batch[0].Result.Value).IsEqualTo("confirmed");
        _ = await Assert.That(batch[1].Result.Found).IsFalse();
        _ = await Assert.That(batch[2].Result.Value).IsEqualTo("confirmed");
    }

    /// <summary>A completed handoff removes a cached overlay refusal without resending any mutation.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CachedOverlayEndsBeforeAtomicAdmission(CancellationToken token)
    {
        var before = DescribeRange();
        before.Overlays.Add(
            new ClusterTopologyOverlay
            {
                Parent = before.Ranges[0].RangeId,
                Target = Target,
                Attempt = Guid.NewGuid().ToString("N"),
                ThroughHash = 42,
            });
        var after = ClusterTopologyResponse.Parser.ParseFrom(before.ToByteArray());
        after.Revision++;
        after.MapRevision++;
        after.Overlays.Clear();
        after.Retired.Add(before.Ranges[0].RangeId);
        after.Ranges[0].RangeId = Guid.NewGuid().ToString("N");
        after.Ranges[0].GroupId = Target;
        after.Ranges[0].Epoch++;
        var attempts = 0;
        var refreshes = 0;
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create((_, _, _, _) => Task.FromResult<WireMessage>(before), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        await using var client = new NativeClusterClient(pool, fallback, null, null)
        {
            EndpointFactory = uri => new BinaryCacheClient(uri, null, null, (_, _, _, _) => Task.FromResult<WireMessage>(++refreshes == 1 ? before : after)),
        };
        _ = await client.GetBatchTopologyAsync(token);
        var request = new AtomicRemoveRequest { CacheName = "default", Keys = { "x", "y" } };
        var result = await client.ExecuteAsync(
            "x",
            (_, _, options) =>
            {
                attempts++;
                return ValueTask.FromResult(options.Direct!.Value);
            },
            request,
            token,
            atomicKeys: request.Keys);
        _ = await Assert.That(result.GroupId).IsEqualTo(Target);
        _ = await Assert.That(result.Range!.RangeId).IsEqualTo(Guid.Parse(after.Ranges[0].RangeId));
        _ = await Assert.That(attempts).IsEqualTo(1);
        _ = await Assert.That(refreshes).IsEqualTo(2);
    }

    /// <summary>Only a v2 cursor can be resumed after the partitioner change.</summary>
    [Test]
    public async Task OldScanCursorIsRejected()
    {
        var position = new NativeScanCursor(Guid.ParseExact(Cluster, "N"), 9, "default", 1, "last");
        var encoded = position.Encode();
        _ = await Assert.That(NativeScanCursor.Parse(encoded)).IsEqualTo(position);
        var bytes = Base64Url.DecodeFromChars(encoded);
        bytes[0] = 1;
        var old = Base64Url.EncodeToString(bytes);
        _ = ExceptionAssert.For<ArgumentException>().Throws(old, static value => _ = NativeScanCursor.Parse(value));
    }

    /// <summary>A page can advance across expired keys. A later map cannot continue it or extend a clear.</summary>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The test transport received an unexpected request.</exception>
    [Test]
    public async Task ResumedScanAndClearFenceEachRevision(CancellationToken token)
    {
        var topology = DescribeRange();
        var revision = topology.Revision;
        var pages = 0;
        var removals = new List<(string Key, ulong Revision)>();
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create((_, _, _, _) => Task.FromResult<WireMessage>(topology), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        await using var client = new NativeClusterClient(pool, fallback, null, null)
        {
            EndpointFactory = uri => new BinaryCacheClient(uri, null, null, (_, msg, _, call) => InvokeAsync(msg, call)),
        };

        var first = await client.Scans.ReadAsync("default", 2, null, token);
        _ = await Assert.That(first.Keys.Length).IsEqualTo(0);
        var cursor = await Assert.That(first.NextCursor).IsNotNull();
        var next = await client.Scans.ReadAsync("default", 2, cursor, token);
        _ = await Assert.That(next.Keys[0]).IsEqualTo("b");
        _ = await Assert.That(next.NextCursor).IsNull();

        var results = await client.Scans.ClearAsync("default", token);
        _ = await Assert.That(results.Length).IsEqualTo(1);
        _ = await Assert.That(results[0].RemovedCount).IsEqualTo(1L);
        _ = await Assert.That(results[0].Succeeded).IsFalse();
        _ = await Assert.That(removals.Count).IsEqualTo(1);
        _ = await Assert.That(removals[0]).IsEqualTo(("b", topology.Revision));
        var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, CacheScanPage>(
            new ValueTask<CacheScanPage>(client.Scans.ReadAsync("default", 2, first.NextCursor, token)),
            TimeSpan.FromSeconds(2),
            TimeProvider.System,
            token);
        _ = await Assert.That(error.Status.Detail).IsEqualTo(ClusterScanContract.RevisionChangedDetail);
        _ = await Assert.That(pages).IsEqualTo(3);
        return;

        Task<WireMessage> InvokeAsync(WireMessage message, BinaryCallOptions options)
        {
            if (message is RemoveAsyncRequest remove)
            {
                removals.Add((remove.Key, options.Direct!.Value.Range!.ClearRevision));
                revision++;
                return Task.FromResult<WireMessage>(new RemoveAsyncResponse { Removed = true });
            }

            if (message is not ClusterScanRequest request)
                throw new InvalidOperationException("Expected a scan request.");
            var response = new ClusterScanResponse { Revision = revision };
            if (request.GroupId.Length != 0)
                FillPage(request, response, ++pages);

            return Task.FromResult<WireMessage>(response);
        }
    }

    /// <summary>Refreshing a refused call must skip a reachable but stale mirror.</summary>
    /// <param name="leaderChange">Whether leadership changes at the same map revision.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The test transport received an unexpected request.</exception>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ScanSkipsStaleMirror(bool leaderChange, CancellationToken token)
    {
        var before = DescribeRange();
        var after = ClusterTopologyResponse.Parser.ParseFrom(before.ToByteArray());
        if (leaderChange)
        {
            after.Groups[0].LeaderNodeId = "n2";
            after.Groups[0].LeaderTerm++;
        }
        else
        {
            after.Revision++;
        }

        var refreshes = 0;
        var served = 0;
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create((_, _, _, _) => Task.FromResult<WireMessage>(before), policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        await using var client = new NativeClusterClient(pool, fallback, null, null)
        {
            EndpointFactory = uri => new BinaryCacheClient(
                uri,
                null,
                null,
                (_, message, _, _) =>
                {
                    if (message is ClusterTopologyRequest)
                        return Task.FromResult<WireMessage>(++refreshes == 1 ? before : after);

                    if (message is not ClusterScanRequest request)
                        throw new InvalidOperationException("Expected a scan request.");
                    var response = new ClusterScanResponse { Revision = after.Revision };
                    if (request.GroupId.Length != 0)
                    {
                        ValidateScan(request, after, leaderChange, uri);
                        served++;
                        response.Keys.Add("x");
                        response.AfterKey = "x";
                    }

                    return Task.FromResult<WireMessage>(response);
                }),
        };
        var page = await client.Scans.ReadAsync("default", 1, null, token);
        _ = await Assert.That(page.Keys[0]).IsEqualTo("x");
        _ = await Assert.That(refreshes).IsEqualTo(2);
        _ = await Assert.That(served).IsEqualTo(1);
    }

    /// <summary>Exercise the public typed methods and the distributed provider's RPCs against a warmed map.</summary>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="InvalidOperationException">The test transport received an unexpected request.</exception>
    [Test]
    public async Task WarmPointCallsUseOneAttempt(CancellationToken token)
    {
        const string key = "hot{key}";
        var topology = DescribeRange();
        var discoveries = 0;
        var calls = new List<BinaryOperation>();
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        var pool = SingleNodeClientPool.Create(
            (_, _, _, _) =>
            {
                discoveries++;
                return Task.FromResult<WireMessage>(topology);
            },
            policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        var serializer = RemoteClientSessionFactory.CreateSerializer();
        await using var session = new RemoteClientSession(pool, fallback, serializer);
        await using var client = new NativeClusterClient(pool, fallback, null, null)
        {
            EndpointFactory = Factory,
        };
        var cache = new RemoteCache<string>("default", fallback, pool, serializer, client);
        await using var distributed = new RemoteDistributedCache(session, "default", new RemoteCache<byte[]>.RemoteCacheRpc("default", fallback, pool, serializer, client));
        _ = await client.GetBatchTopologyAsync(token);
        await ExercisePointCallsAsync(cache, key, token);
        await distributed.SetAsync(key, [1], null, null, TimeSpan.TicksPerMinute, token);
        _ = await distributed.GetAsync(key, token);
        await distributed.RefreshAsync(key, token);
        await distributed.RemoveAsync(key, token);
        _ = await Assert.That(discoveries).IsEqualTo(1);
        await CheckCallsAsync(calls);
        return;

        BinaryCacheClient Factory(Uri uri)
        {
            return new BinaryCacheClient(uri, null, null, (op, msg, _, call) => InvokeAsync(op, msg, call));
        }

        Task<WireMessage> InvokeAsync(BinaryOperation operation, WireMessage message, BinaryCallOptions options)
        {
            if (options.Direct is not { GroupId: Source, Range: { } stamp } || stamp.Hash != RangePartitioner.Hash(key) || stamp.RangeId != Guid.Parse(topology.Ranges[0].RangeId))
                throw new InvalidOperationException("The point operation bypassed direct ownership.");

            if (operation == BinaryOperation.GetDistributed && (message is not GetDistributedAsyncRequest { OperationId.Length: > 0 } ||
                                                                !BinaryClientProtocol.RequiresConfirmedOutcome(operation, true, true)))
                throw new InvalidOperationException("A sliding read lost its renewal identity or can be replayed blindly.");

            calls.Add(operation);
            return Task.FromResult(PointReply(operation));
        }
    }

    /// <summary>Range discovery is shared by warm calls and each call has one direct data attempt.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task WarmRangeUsesOneDataRequest(CancellationToken token)
    {
        const string key = "a{literal}";
        var topology = DescribeRange();
        var range = topology.Ranges[0];
        var discovered = 0;
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = SingleNodeClientPool.Create(
            (_, _, _, _) =>
            {
                discovered++;
                return Task.FromResult<WireMessage>(ClusterTopologyResponse.Parser.ParseFrom(topology.ToByteArray()));
            },
            policy);
        var fallback = new EndpointFailover(["node-0"], "node-0", TimeSpan.FromSeconds(30), TimeProvider.System);
        await using var client = new NativeClusterClient(pool, fallback, null, null);
        var attempts = new List<ClusterDirectHint>();
        for (var i = 1; i <= 2; i++)
        {
            var hint = await client.ExecuteAsync(
                key,
                static (_, calls, options) =>
                {
                    var call = new ClusterDirectCall
                    {
                        Operation = BinaryOperation.SetEntry,
                        Hint = options.Direct!.Value,
                        Body = new byte[] { 17, 29 },
                    };
                    var parsed = ClusterDirectCall.Parser.ParseFrom(call.ToByteArray());
                    calls.Add(parsed.Hint);
                    return ValueTask.FromResult(parsed.Hint);
                },
                attempts,
                token);
            _ = await Assert.That(hint.GroupId).IsEqualTo(Source);
            _ = await Assert.That(hint.Range).IsEqualTo(new NativeRangeStamp(Guid.ParseExact(Cluster, "N"), Guid.Parse(range.RangeId), 1, Guid.Empty, RangePartitioner.Hash(key)));
            _ = await Assert.That(attempts.Count).IsEqualTo(i);
            _ = await Assert.That(discovered).IsEqualTo(1);
        }
    }

    private static async Task CheckCallsAsync(List<BinaryOperation> calls)
    {
        _ = await Assert.That(string.Join(',', calls.ConvertAll(static operation => Enum.GetName(operation)))).IsEqualTo(
            "SetEntry,GetEntry,GetValue,Remove,TryAddEntry,TryAddEntry,Touch,Touch,RemoveExpiration,Update,Update," +
            "GetExpiration,GetOrAdd,SetDistributed,GetDistributed,RefreshDistributed,Remove");
    }

    private static ClusterTopologyResponse DescribeRange() => Describe(Source, 3, 4);

    private static string EntryVersion()
    {
        var version = GC.AllocateArray<byte>(EntryVersionWire.Size);
        version[0] = EntryVersionWire.Version;
        version[1] = 1;
        version[17] = 1;
        return EntryVersionWire.ToToken(version);
    }

    private static async Task ExercisePointCallsAsync(RemoteCache<string> cache, string key, CancellationToken token)
    {
        await cache.SetAsync(key, "a", cancellationToken: token);
        _ = await cache.GetEntryAsync(key, token);
        _ = await cache.GetValueAsync(key, token);
        _ = await cache.RemoveAsync(key, token);
        _ = await cache.TryAddAsync(key, "a", cancellationToken: token);
        await cache.AddAsync(key, "a", cancellationToken: token);
        _ = await cache.TouchAsync(key, TimeSpan.FromMinutes(1), token);
        _ = await cache.TouchAsync(key, DateTimeOffset.UtcNow.AddMinutes(2), token);
        _ = await cache.RemoveExpirationAsync(key, token);
        _ = await cache.UpdateAsync(key, "b", token);
        _ = await cache.TryUpdateAsync(key, "b", EntryVersion(), token);
        _ = await cache.GetExpirationAsync(key, token);
        _ = await cache.GetOrAddAsync(key, static (_, _) => Task.FromResult<string?>("a"), cancellationToken: token);
    }

    private static void FillPage(ClusterScanRequest request, ClusterScanResponse response, int pages)
    {
        if (pages == 1)
        {
            response.More = true;
            response.AfterKey = "a";
        }
        else
        {
            if (pages == 2 && !string.Equals(request.AfterKey, "a", StringComparison.Ordinal))
                throw new InvalidOperationException("The continuation did not resume after the expired key.");
            response.Keys.Add("b");
            response.Keys.Add("c");
            response.AfterKey = "c";
        }
    }

    private static WireMessage PointReply(BinaryOperation operation) => operation switch
    {
        BinaryOperation.SetEntry or BinaryOperation.SetDistributed => SetAsyncResponse.Instance,
        BinaryOperation.GetEntry => new GetEntryAsyncResponse(),
        BinaryOperation.GetValue => new GetValueAsyncResponse(),
        BinaryOperation.Remove => new RemoveAsyncResponse { Removed = true },
        BinaryOperation.TryAddEntry => new TryAddAsyncResponse { Added = true },
        BinaryOperation.Touch => new TouchAsyncResponse { Found = true },
        BinaryOperation.RemoveExpiration => new RemoveExpirationAsyncResponse { Found = true },
        BinaryOperation.Update => new UpdateAsyncResponse { Updated = true },
        BinaryOperation.GetExpiration => new GetExpirationAsyncResponse(),
        BinaryOperation.GetOrAdd => new GetOrAddAsyncResponse { Added = true },
        BinaryOperation.GetDistributed => GetDistributedAsyncResponse.FromOwnedPayload(true, [1]),
        BinaryOperation.RefreshDistributed => RefreshDistributedAsyncResponse.Instance,
        _ => throw new InvalidOperationException("Unexpected operation."),
    };

    private static Task<WireMessage> ReadReplyAsync(string key, bool refuse)
    {
        if (refuse)
            return Task.FromException<WireMessage>(new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, "read_quorum_unconfirmed")));

        var reply = string.Equals(key, "deleted", StringComparison.Ordinal)
            ? new GetValueAsyncResponse()
            : new GetValueAsyncResponse { Found = true, Value = new CacheValue { StringValue = "confirmed" } };
        return Task.FromResult<WireMessage>(reply);
    }

    private static void ValidateScan(ClusterScanRequest request, ClusterTopologyResponse after, bool leaderChange, Uri uri)
    {
        if (leaderChange && string.Equals(uri.AbsoluteUri, First, StringComparison.Ordinal))
            throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.Unavailable, ClusterNativeRedirect.RouteUnavailable));
        if (request.Revision != after.Revision || !string.Equals(uri.AbsoluteUri, leaderChange ? Second : First, StringComparison.Ordinal))
            throw new InvalidOperationException("Stale page request.");
    }
}
