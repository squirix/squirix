using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Adapters.Wire;
using Squirix.Server.Cluster;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Runtime.Invocation;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Binary;
using Squirix.Transport.Wire.Cache;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Arguments;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Adapters.Wire;

/// <summary>The adapter resolves key ownership before any idempotency or pipeline work, for every single-key RPC.</summary>
public sealed class SquirixServiceAdapterRoutingTests : DisposableServerUnitTestBase
{
    private const string OperationId = "0123456789abcdef0123456789abcdef";
    private const string Remote = "node-b";
    private const string Self = "node-a";

    private readonly Meter _testMeter = new("test-adapter-routing");

    /// <summary>A client call for a key owned by another node is forwarded and never reaches the idempotency coordinator or the cache operations.</summary>
    [Test]
    public async Task ForwardedCallSkipsIdempotencyAndCache()
    {
        var invoker = new CapturingCallInvoker(static method => CreateResponse(method));
        await using var policy = CreatePolicy();
        var adapter = CreateAdapter(invoker, policy, false);

        foreach (var call in CreateCalls())
            await call(adapter, CancellationToken.None);

        string[] methods = ["GetEntry", "GetExpiration", "GetOrAdd", "GetValue", "Remove", "RemoveExpiration", "SetEntry", "Touch", "TryAddEntry", "Update"];
        _ = await Assert.That(invoker.Requests.Count).IsEqualTo(methods.Length);
        for (var i = 0; i < methods.Length; i++)
            _ = await Assert.That(invoker.Methods[i]).IsEqualTo(methods[i]);
    }

    /// <summary>A trusted internal owner RPC that reaches a node which does not own the key is refused before idempotency or the cache, reads included.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task InternalCallToNonOwnerIsStaleOwner(CancellationToken cancellationToken)
    {
        var invoker = new CapturingCallInvoker(static method => CreateResponse(method));
        await using var policy = CreatePolicy();
        var adapter = CreateAdapter(invoker, policy, true);

        foreach (var call in CreateCalls())
        {
            var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
                call(adapter, CancellationToken.None),
                TimeSpan.FromSeconds(30),
                TimeProvider.System,
                cancellationToken);
            _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.FailedPrecondition);
            _ = await Assert.That(failure.FindTrailer("squirix-error-code")).IsEqualTo("stale-owner");
        }

        _ = await Assert.That(invoker.Requests.Count).IsEqualTo(0);
    }

    /// <summary>For every single-key RPC, a reroute after a stale answer sends the same request, so the leader sees the operation id of the first attempt.</summary>
    [Test]
    public async Task RerouteKeepsOperationId()
    {
        await using var policy = CreatePolicy();
        foreach (var call in CreateCalls())
            await AssertRerouteSendsSameRequestAsync(call, policy);
    }

    /// <summary>Forwarding takes ownership of the borrowed value once, including when the first owner redirects the write.</summary>
    [Test]
    public async Task RerouteReusesOwnedDistributedValue()
    {
        ReadOnlyMemory<byte> borrowed = new byte[64 * 1024];
        var request = new SetDistributedAsyncRequest { CacheName = "c", Key = "k", OperationId = OperationId, Value = borrowed };
        var forwarded = new List<ReadOnlyMemory<byte>>(2);
        var invoker = new CapturingCallInvoker(
            static _ => new SetAsyncResponse(),
            () =>
            {
                forwarded.Add(request.Value);
                return forwarded.Count == 1 ? StaleOwnerWithHint("node-c") : null;
            });
        await using var policy = CreatePolicy();
        var adapter = CreateAdapter(invoker, policy, false, new FakeLeaderTable(Self, new LeaderRoute(Remote, 2)));

        _ = await adapter.Mutations.SetDistributedAsync(request, CancellationToken.None);

        _ = await Assert.That(forwarded.Count).IsEqualTo(2);
        _ = await Assert.That(forwarded[0].Equals(borrowed)).IsFalse();
        _ = await Assert.That(forwarded[0].Equals(forwarded[1])).IsTrue();
        _ = await Assert.That(forwarded[0].Span.SequenceEqual(borrowed.Span)).IsTrue();
    }

    /// <summary>With the static table a stale answer of the owner reaches the client unchanged after one forward, without any wait.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FlagOffForwardsOnceToOwner(CancellationToken cancellationToken)
    {
        var invoker = new CapturingCallInvoker(static method => CreateResponse(method), static () => StaleOwnerWithHint("node-c"));
        await using var policy = CreatePolicy();
        var adapter = CreateAdapter(invoker, policy, false);

        var failure = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            adapter.Mutations.SetEntryAsync(new SetEntryAsyncRequest { CacheName = "c", Key = "k", Entry = CreateEntry(), OperationId = OperationId }, CancellationToken.None)
                   .AsTask(),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(failure.StatusCode).IsEqualTo(FrameStatus.FailedPrecondition);
        _ = await Assert.That(failure.FindTrailer("squirix-error-code")).IsEqualTo("stale-owner");
        _ = await Assert.That(invoker.Requests.Count).IsEqualTo(1);
    }

    /// <inheritdoc />
    protected override void DisposeManaged() => _testMeter.Dispose();

    private static object CreateResponse(string method) => method switch
    {
        "GetEntry" => new GetEntryAsyncResponse(),
        "GetExpiration" => new GetExpirationAsyncResponse(),
        "GetOrAdd" => new GetOrAddAsyncResponse(),
        "GetValue" => new GetValueAsyncResponse(),
        "Remove" => new RemoveAsyncResponse(),
        "RemoveExpiration" => new RemoveExpirationAsyncResponse(),
        "SetEntry" => new SetAsyncResponse(),
        "Touch" => new TouchAsyncResponse(),
        "TryAddEntry" => new TryAddAsyncResponse(),
        "Update" => new UpdateAsyncResponse(),
        _ => throw new ArgumentOutOfRangeException(nameof(method), method, "Unsupported method."),
    };

    private static Func<RoutedCacheOperations<StoredValue>, CancellationToken, Task>[] CreateCalls() =>
    [
        static async (adapter, context) => _ = await adapter.Reads.GetEntryAsync(new GetEntryAsyncRequest { CacheName = "c", Key = "k" }, context),
        static async (adapter, context) => _ = await adapter.Reads.GetExpirationAsync(new GetExpirationAsyncRequest { CacheName = "c", Key = "k" }, context),
        static async (adapter, context) => _ = await adapter.Mutations.GetOrAddAsync(
            new GetOrAddAsyncRequest { CacheName = "c", Key = "k", Entry = CreateEntry(), OperationId = OperationId },
            context),
        static async (adapter, context) => _ = await adapter.Reads.GetValueAsync(new GetValueAsyncRequest { CacheName = "c", Key = "k" }, context),
        static async (adapter, context) => _ = await adapter.Mutations.RemoveAsync(new RemoveAsyncRequest { CacheName = "c", Key = "k", OperationId = OperationId }, context),
        static async (adapter, context) => _ = await adapter.Mutations.RemoveExpirationAsync(
            new RemoveExpirationAsyncRequest { CacheName = "c", Key = "k", OperationId = OperationId },
            context),
        static async (adapter, context) => _ = await adapter.Mutations.SetEntryAsync(
            new SetEntryAsyncRequest { CacheName = "c", Key = "k", Entry = CreateEntry(), OperationId = OperationId },
            context),
        static async (adapter, context) => _ = await adapter.Mutations.TouchAsync(
            new TouchAsyncRequest { CacheName = "c", Key = "k", Expiration = CreateEntry().Expiration, OperationId = OperationId },
            context),
        static async (adapter, context) => _ = await adapter.Mutations.AddEntryIfAbsentAsync(
            new TryAddEntryAsyncRequest { CacheName = "c", Key = "k", Entry = CreateEntry(), OperationId = OperationId },
            context),
        static async (adapter, context) => _ = await adapter.Mutations.UpdateAsync(
            new UpdateAsyncRequest { CacheName = "c", Key = "k", Entry = CreateEntry(), OperationId = OperationId },
            context),
    ];

    private static async Task AssertRerouteSendsSameRequestAsync(Func<RoutedCacheOperations<StoredValue>, CancellationToken, Task> call, ServerCallPolicy policy)
    {
        var calls = 0;
        var invoker = new CapturingCallInvoker(static method => CreateResponse(method), () => ++calls == 1 ? StaleOwnerWithHint("node-c") : null);
        var adapter = CreateAdapter(invoker, policy, false, new FakeLeaderTable(Self, new LeaderRoute(Remote, 2)));

        await call(adapter, CancellationToken.None);

        _ = await Assert.That(invoker.Requests.Count).IsEqualTo(2);
        _ = await Assert.That(invoker.Requests[1]).IsSameReferenceAs(invoker.Requests[0]);
    }

    private static ServerCallException StaleOwnerWithHint(string leader) => StaleOwnerFailure.Create(leader, Remote, 3);

    private static CacheEntryWire CreateEntry() => new() { Expiration = TimeSpan.FromMinutes(1) };

    private static RoutedCacheOperations<StoredValue> CreateAdapter(CapturingCallInvoker invoker, ServerCallPolicy policy, bool internalCall, IGroupLeaderTable? table = null)
    {
        var ownership = INodeOwnershipResolver.Mock(MockBehavior.Strict);
        _ = ownership.SelfNodeId.Returns(Self);
        _ = ownership.GetOwner(Arg.Any<string>(), Arg.Any<string>()).Returns(Remote);
        var invocation = IRemoteInvocationState.Mock(MockBehavior.Strict);
        _ = invocation.IsInternalOwnerInvocation.Returns(internalCall);
        var gate = IBackpressureGate.Mock(MockBehavior.Strict);
        _ = gate.AcquireAsync(Arg.Any<string>(), Arg.Any<string>(), Arg.Any<string>(), Arg.Any<CancellationToken>())
                .ReturnsAsync(ValueTask.FromResult((Decision.Accepted(), Lease.Empty)));
        var clientIds = IBackpressureClientIdResolver.Mock(MockBehavior.Strict);
        _ = clientIds.Resolve().Returns("client");
        var pool = IServerClientPool.Mock(MockBehavior.Strict);
        _ = pool.ForNode(Arg.Any<string>()).Returns(invoker);
        _ = pool.PolicyFor(Arg.Any<string>()).Returns(policy);

        var router = table == null
            ? OwnerRouters.Static(ownership.Object, invocation.Object, Self)
            : new OwnerRouter(
                ownership.Object,
                invocation.Object,
                RingAgreements.Create(),
                table,
                OwnerRouters.LeaderWait,
                TimeProvider.System,
                OwnerRouters.Locator(Self, Remote, "node-c"));

        // The cache operations and the coordinator have no setups: any call to them fails the test.
        return new RoutedCacheOperations<StoredValue>(
            IInboundEndpointCacheOperations<StoredValue>.Mock(MockBehavior.Strict).Object,
            router,
            new OwnerRpcForwarder(pool.Object, gate.Object, clientIds.Object, RingAgreements.Create()),
            false,
            TimeProvider.System);
    }

    private ServerCallPolicy CreatePolicy() => new(
        new ServerCallPolicyInstrumentation(new ServerCallPolicyMetrics(_testMeter), new ServerRpcTimeoutMetrics(_testMeter)),
        TimeProvider.System);
}
