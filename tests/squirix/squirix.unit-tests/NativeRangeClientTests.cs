using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.Testing;
using Squirix.TestKit;
using Squirix.Transport;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Exercises range-mode batch dispatch and the retry boundary with injected direct responses.</summary>
public sealed class NativeRangeClientTests
{
    private const string Key = "one{shared}";
    private const string NextLeader = "https://localhost:55822/";
    private const string Other = "00000000000000000000000000000005";
    private const string Parent = "00000000000000000000000000000004";
    private const string Peer = "two{shared}";
    private const string Source = "00000000000000000000000000000002";
    private const string Target = "00000000000000000000000000000003";

    /// <summary>A definite stale-leader refusal changes the endpoint and term, retaining the original identity and deadline.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task FollowsNewLeaderWithinOriginalBudget(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        await using var policy = new CallPolicy(clock, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = Discovery(Describe(), policy);
        await using var client = Client(pool, clock);
        var expectedDeadline = (clock.GetUtcNow() + CallPolicyDefaults.OperationDeadline).UtcDateTime;
        var attempts = new List<(BinaryCacheClient Endpoint, ClusterDirectHint Hint, DateTime Deadline, string? Id)>();
        var result = await client.ExecuteAsync(
            Key,
            (endpoint, request, options) =>
            {
                var hint = options.Direct!.Value;
                var frame = BinaryClientProtocol.Capture(BinaryOperation.SetEntry, request, true, hint);
                attempts.Add((endpoint, hint, options.Deadline, frame.MutationOperationId));
                if (attempts.Count > 1)
                    return ValueTask.FromResult(true);

                clock.Advance(TimeSpan.FromMilliseconds(125));
                var redirect = new ClusterNativeRedirect { Address = NextLeader, Hint = hint with { Term = 4 } };
                throw new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, ClusterNativeRedirect.Detail, Redirect: redirect));
            },
            Write(Key),
            token);

        _ = await Assert.That(result).IsTrue();
        _ = await Assert.That(attempts.Count).IsEqualTo(2);
        var (original, current) = (attempts[0], attempts[1]);
        _ = await Assert.That(ReferenceEquals(original.Endpoint, current.Endpoint)).IsFalse();
        _ = await Assert.That(current.Hint).IsEqualTo(original.Hint with { Term = 4 });
        _ = await Assert.That(current.Hint.Range?.RangeId).IsEqualTo(Guid.ParseExact(Parent, "N"));
        _ = await Assert.That((original.Deadline, current.Deadline)).IsEqualTo((expectedDeadline, expectedDeadline));
        _ = await Assert.That(string.IsNullOrEmpty(original.Id)).IsFalse();
        _ = await Assert.That(current.Id).IsEqualTo(original.Id);
    }

    /// <summary>An ambiguous atomic result cannot be replayed as a new call or decomposed into per-key retries.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task LostAtomicReplyRemainsUnknown(CancellationToken token)
    {
        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = Discovery(Describe(), policy);
        await using var client = Client(pool, TimeProvider.System);
        var request = new AtomicRemoveRequest { CacheName = "cache", Keys = { Key, Peer } };
        var sent = new List<string?>();
        var operation = client.ExecuteAsync<AtomicRemoveRequest, int>(
            Key,
            (_, change, options) =>
            {
                sent.Add(BinaryClientProtocol.Capture(BinaryOperation.AtomicRemove, change, true, options.Direct).MutationOperationId);
                throw BinaryClientProtocol.UnknownOutcome();
            },
            request,
            token,
            atomicKeys: request.Keys);

        _ = await AsyncAssert.ThrowsAsync<CommitOutcomeUnknownException, int>(operation, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(sent.Count).IsEqualTo(1);
        _ = await Assert.That(request.OperationId.Length).IsGreaterThan(0);
        _ = await Assert.That(sent[0]).IsEqualTo(request.OperationId);
    }

    /// <summary>A pending item blocks only its own group. Both occurrences keep their result positions and separate identities.</summary>
    /// <param name="readOnly">Whether to dispatch reads instead of writes.</param>
    /// <param name="token">Test cancellation.</param>
    /// <exception cref="SquirixTransportException">The independent owner refuses the request.</exception>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OwnersRunInParallelAndDuplicatesInOrder(bool readOnly, CancellationToken token)
    {
        var clock = TimeProvider.System;
        await using var policy = new CallPolicy(clock, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = Discovery(Describe(true), policy);
        await using var client = Client(pool, clock);
        var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var failure = new SquirixTransportException(new CallStatus(CacheTransportStatusCode.FailedPrecondition, "independent refusal"));
        var calls = new (BinaryCacheClient Endpoint, ClusterDirectHint Hint, string? Identity)?[3];
        var items = new[] { (Key, 0), (Peer, 1), (Key, 2) };
        var batch = RemoteBatch.RunAsync(
            items,
            static item => item.Item1,
            static (cluster, stopping) => cluster.GetBatchTopologyAsync(stopping),
            client,
            (cluster, item, stopping) => cluster.ExecuteAsync(item.Item1, SendAsync, item, stopping, readOnly).AsTask(),
            token);

        try
        {
            await Task.WhenAll(started.Task, failed.Task).WaitAsync(TimeSpan.FromSeconds(2), TimeProvider.System, token);
            _ = await Assert.That(calls[2] != null).IsFalse();
        }
        finally
        {
            _ = release.TrySetResult();
        }

        var results = await batch;
        _ = await Assert.That(results.Count).IsEqualTo(3);
        _ = await Assert.That((results[0].Succeeded, results[0].Result)).IsEqualTo((true, 0));
        _ = await Assert.That(results[1].Error).IsSameReferenceAs(failure);
        _ = await Assert.That((results[2].Succeeded, results[2].Result)).IsEqualTo((true, 2));
        await CheckAttemptsAsync(calls, readOnly);
        return;

        async ValueTask<int> SendAsync(BinaryCacheClient endpoint, (string Name, int Index) item, BinaryCallOptions options)
        {
            var frame = readOnly
                ? BinaryClientProtocol.Capture(BinaryOperation.GetValue, new GetValueAsyncRequest { CacheName = "cache", Key = item.Name }, true, options.Direct)
                : BinaryClientProtocol.Capture(BinaryOperation.SetEntry, Write(item.Name), true, options.Direct);
            calls[item.Index] = (endpoint, options.Direct!.Value, frame.MutationOperationId);
            if (item.Index == 0)
            {
                _ = started.TrySetResult();
                await release.Task.WaitAsync(options.CancellationToken);
            }
            else if (item.Index == 1)
            {
                _ = failed.TrySetResult();
                throw failure;
            }

            return item.Index;
        }
    }

    /// <summary>Rejects cross-owner, same-owner split and partially transferred ranges before any data call.</summary>
    /// <param name="split">Whether the keys occupy separate ranges.</param>
    /// <param name="separateOwners">Whether the ranges have different owners.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true, true)]
    [Arguments(true, false)]
    [Arguments(false, false)]
    public async Task RefusesUnstableAtomicBoundsBeforeSending(bool split, bool separateOwners, CancellationToken token)
    {
        var response = Describe(split);
        if (!split)
            response.Overlays.Add(new ClusterTopologyOverlay { Parent = Parent, Target = Target, Attempt = Other, ThroughHash = 0 });
        else if (!separateOwners)
            response.Ranges[1].GroupId = Source;

        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(30), 1, peer: "discovery");
        await using var pool = Discovery(response, policy);
        await using var client = Client(pool, TimeProvider.System);
        var sends = 0;
        var request = new AtomicRemoveRequest { CacheName = "cache", Keys = { Key, Peer } };
        var operation = client.ExecuteAsync(Key, (_, _, _) => ValueTask.FromResult(++sends), request, token, atomicKeys: request.Keys);
        var error = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(operation, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(error.StatusCode).IsEqualTo(CacheTransportStatusCode.FailedPrecondition);
        _ = await Assert.That(sends).IsEqualTo(0);
    }

    private static byte[] Boundary(UInt128 value)
    {
        var final = value == RangeBoundaryCodec.EndOfSpace;
        var bytes = new byte[final ? RangeBoundaryCodec.EndSize : RangeBoundaryCodec.FiniteSize];
        return RangeBoundaryCodec.TryWrite(bytes, value, final, out _) ? bytes : throw new InvalidOperationException();
    }

    private static async Task CheckAttemptsAsync((BinaryCacheClient Endpoint, ClusterDirectHint Hint, string? Identity)?[] calls, bool readOnly)
    {
        var (firstEndpoint, firstHint, firstIdentity) = calls[0]!.Value;
        var (independentEndpoint, independentHint, _) = calls[1]!.Value;
        var (repeatedEndpoint, repeatedHint, repeatedIdentity) = calls[2]!.Value;
        _ = await Assert.That(firstHint.GroupId).IsNotEqualTo(independentHint.GroupId);
        _ = await Assert.That(firstHint.Range?.Hash).IsEqualTo(RangePartitioner.Hash(Key));
        _ = await Assert.That(independentHint.Range?.Hash).IsEqualTo(RangePartitioner.Hash(Peer));
        _ = await Assert.That(firstHint).IsEqualTo(repeatedHint);
        _ = await Assert.That(ReferenceEquals(firstEndpoint, independentEndpoint)).IsFalse();
        _ = await Assert.That(repeatedEndpoint).IsSameReferenceAs(firstEndpoint);
        if (!readOnly)
        {
            _ = await Assert.That(string.IsNullOrEmpty(firstIdentity) || string.IsNullOrEmpty(repeatedIdentity)).IsFalse();
            _ = await Assert.That(string.Equals(firstIdentity, repeatedIdentity, StringComparison.Ordinal)).IsFalse();
        }
    }

    private static NativeClusterClient Client(IClientPool pool, TimeProvider clock) =>
        new(pool, new EndpointFailover(["seed"], "seed", TimeSpan.FromSeconds(30), clock), null, null);

    private static ClusterTopologyResponse Describe(bool split = false)
    {
        var response = new ClusterTopologyResponse
        {
            Version = 2,
            ClusterId = "00000000000000000000000000000001",
            Revision = 10,
            MapRevision = 7,
            Nodes =
            {
                new ClusterTopologyNode { NodeId = "a", NativeAddress = "https://localhost:55821/", Incarnation = "0000000000000000000000000000000a" },
                new ClusterTopologyNode { NodeId = "b", NativeAddress = NextLeader, Incarnation = "0000000000000000000000000000000b" },
                new ClusterTopologyNode { NodeId = "c", NativeAddress = "https://localhost:55823/", Incarnation = "0000000000000000000000000000000c" },
            },
            Groups = { Group(Source, "a"), Group(Target, "b") },
        };
        var cut = split ? Math.Max(RangePartitioner.Hash(Key), RangePartitioner.Hash(Peer)) : RangeBoundaryCodec.EndOfSpace;
        response.Ranges.Add(new ClusterTopologyRange { RangeId = Parent, GroupId = Source, Epoch = 1, Start = Boundary(0), End = Boundary(cut) });
        if (split)
            response.Ranges.Add(new ClusterTopologyRange { RangeId = Other, GroupId = Target, Epoch = 1, Start = Boundary(cut), End = Boundary(RangeBoundaryCodec.EndOfSpace) });

        return response;
    }

    private static IClientPool Discovery(ClusterTopologyResponse response, CallPolicy policy) => SingleNodeClientPool.Create(
        (operation, request, _, _) => operation == BinaryOperation.ClusterTopology && request is ClusterTopologyRequest { Version: 2 }
            ? Task.FromResult<WireMessage>(response)
            : throw new InvalidOperationException("Unexpected discovery request."),
        policy);

    private static ClusterTopologyGroup Group(string id, string leader) => new()
    {
        GroupId = id,
        LeaderNodeId = leader,
        LeaderTerm = 3,
        Configuration = 2,
        Voters =
        {
            new ClusterTopologyVoter { NodeId = "a" },
            new ClusterTopologyVoter { NodeId = "b" },
            new ClusterTopologyVoter { NodeId = "c" },
        },
    };

    private static SetEntryAsyncRequest Write(string key) =>
        new() { CacheName = "cache", Key = key, Entry = new CacheEntryWire { Value = new CacheValue { StringValue = "value" } } };
}
