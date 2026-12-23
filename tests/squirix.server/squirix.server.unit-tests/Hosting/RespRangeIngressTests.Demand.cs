using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Networking.Resp;
using Squirix.Server.Node.App.Decorators;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

public sealed partial class RespRangeIngressTests
{
    /// <summary>A local or relayed RESP mutation is charged exactly once at the executing dispatcher.</summary>
    /// <param name="forward">Whether the request is forwarded.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RespChargesOnlyTheExecutingOwner(bool forward, CancellationToken token)
    {
        var owner = new MeasuredOwner();
        await using var host = await CreateHostAsync(null, token, owner);
        var local = new Peer { Local = true };
        var recipient = new CacheCommands(host.Services.Require<CacheRequestDispatcher>(), null, TimeProvider.System, true, NullLogger.Instance, local);
        var ingress = forward ? new Peer { Recipient = recipient } : local;
        var reply = await RunAsync(host, ingress, RespTestHost.Command("DEL", Key, Other), token);
        _ = await Assert.That(reply).IsEqualTo(":2\r\n");
        _ = await Assert.That(ingress.Frames.Count).IsEqualTo(forward ? 1 : 0);
        _ = await Assert.That(owner.Executions).IsEqualTo(1);
        _ = await Assert.That(owner.Forwarded).IsEqualTo(forward);
        var row = owner.Finish();
        _ = await Assert.That(row.Writes).IsEqualTo(1L);
        _ = await Assert.That(row.ClientBytes).IsEqualTo(owner.Bytes);
        await AssertSingleSuccessAsync(row);
    }

    /// <summary>The native dispatcher's typed read preserves the response object and measures both wire messages.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task NativeReadMeasuresSuccessfulPayloadOnce(CancellationToken token)
    {
        var owner = new MeasuredOwner();
        await using var host = await CreateHostAsync(null, token, owner);
        var dispatcher = host.Services.Require<CacheRequestDispatcher>();
        var context = Direct(BinaryOperation.GetValue, token);
        var request = new GetValueAsyncRequest { CacheName = "native", Key = Key };
        var response = new GetValueAsyncResponse { Found = true, Value = CacheValue.FromOwnedBinary([7, 8, 9]) };
        var reply = await dispatcher.DispatchAsync(
            CacheOperationNames.Get,
            request,
            (_, _, _, _) => ValueTask.FromResult(response),
            context);
        _ = await Assert.That(reply.Status).IsEqualTo(FrameStatus.Ok);
        _ = await Assert.That(reply.Payload).IsSameReferenceAs(response);
        var row = owner.Finish();
        _ = await Assert.That(row.Reads).IsEqualTo(1L);
        _ = await Assert.That(row.ClientBytes).IsEqualTo(request.ToByteArray().LongLength + response.ToByteArray().Length);
        await AssertSingleSuccessAsync(row);
    }

    /// <summary>Route refusal and indeterminate commit have different retry contracts and must not count as successful writes.</summary>
    /// <param name="ambiguous">Whether the mutation outcome is unknown.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task NativeSeparatesRefusalFromUnknownCommit(bool ambiguous, CancellationToken token)
    {
        var owner = new MeasuredOwner
        {
            Failure = ambiguous ? ServerOpContract.CommitOutcomeUnknown() : ServerOpContract.NoLeaderAuthority(),
        };
        await using var host = await CreateHostAsync(null, token, owner);
        var dispatcher = host.Services.Require<CacheRequestDispatcher>();
        var context = Direct(BinaryOperation.AtomicRemove, token);
        var reply = await dispatcher.ExecuteAsync(BinaryOperation.AtomicRemove, RemoveBody(), in context);
        var expected = ambiguous ? BinaryResponse.FromError(ServerOpContract.CommitOutcomeUnknown()).Status : FrameStatus.Unavailable;
        _ = await Assert.That(reply.Status).IsEqualTo(expected);
        var error = await Assert.That(reply.Payload).IsTypeOf<BinaryCallError>();
        _ = await Assert.That(error!.Detail).IsEqualTo(ambiguous ? ServerOpContract.CommitOutcomeUnknownDetail : ClusterNativeRedirect.RouteUnavailable);
        _ = await Assert.That(owner.Executions).IsEqualTo(1);
        var row = owner.Finish();
        _ = await Assert.That(row.Refusals).IsEqualTo(ambiguous ? 0L : 1L);
        _ = await Assert.That(row.Ambiguous).IsEqualTo(ambiguous ? 1L : 0L);
        _ = await Assert.That(row.Failures + row.Completed + row.ClientBytes).IsEqualTo(0L);
        _ = await Assert.That(row.P99Ticks).IsNull();
    }

    /// <summary>Local grant exhaustion is not proof of global namespace exhaustion.</summary>
    /// <param name="full">Whether the quota is exhausted.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task NativePreservesTheExactQuotaRefusal(bool full, CancellationToken token)
    {
        var refusal = new ServerCallException(
            FrameStatus.ResourceExhausted,
            full ? "range_namespace_capacity_exhausted" : "range_namespace_grant_exhausted")
        { RefusedBeforeAppend = true };
        var owner = new MeasuredOwner { Failure = refusal };
        await using var host = await CreateHostAsync(null, token, owner);
        var dispatcher = host.Services.Require<CacheRequestDispatcher>();
        var context = Direct(BinaryOperation.AtomicRemove, token);
        var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            dispatcher.ExecuteAsync(BinaryOperation.AtomicRemove, RemoveBody(), in context).AsTask(), TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That(error).IsSameReferenceAs(refusal);
        var row = owner.Finish();
        _ = await Assert.That(row.Refusals).IsEqualTo(1L);
        _ = await Assert.That(row.LocalGrantExhaustions).IsEqualTo(full ? 0L : 1L);
        _ = await Assert.That(row.CapacityExhaustions).IsEqualTo(full ? 1L : 0L);
        _ = await Assert.That(row.Completed + row.Failures + row.Ambiguous).IsEqualTo(0L);
    }

    private static async Task AssertSingleSuccessAsync(RangeDemand row)
    {
        var hint = Peer.Hint(Key);
        _ = await Assert.That(row.Group).IsEqualTo(Guid.Parse(hint.GroupId));
        _ = await Assert.That(row.Range).IsEqualTo(hint.Range!.RangeId);
        _ = await Assert.That(row.Completed).IsEqualTo(1L);
        _ = await Assert.That(row.Refusals + row.Failures + row.Ambiguous).IsEqualTo(0L);
        _ = await Assert.That(row.Keys.Length).IsEqualTo(1);
        _ = await Assert.That(row.Keys[0]).IsEqualTo(new RangeDemandKey(hint.Range.Hash, 1, 0));
        _ = await Assert.That(row.P99Ticks >= row.QueueTicks).IsTrue();
    }

    private static CacheRequestDispatcher.Request Direct(BinaryOperation operation, CancellationToken token) =>
        new(
            new CacheRequestContext
            {
                Path = CacheOperationPaths.Get(operation),
                RequestAborted = token,
                DirectCall = new ClusterDirectCall { Operation = operation, Hint = Peer.Hint(Key) },
            },
            null,
            Task.CompletedTask);

    private static byte[] RemoveBody()
    {
        var request = new AtomicRemoveRequest { CacheName = "native", OperationId = RpcOperationIdentity.New() };
        request.Keys.Add(Key);
        request.Keys.Add(Other);
        return request.ToByteArray();
    }

    private sealed class MeasuredOwner : IAtomicSlotRemove
    {
        private readonly FakeTimeProvider _clock = new();
        private readonly RangeSamplingPolicy _policy = new(1, 1, 1);

        internal MeasuredOwner()
        {
            Meter = new RangeTelemetry(_clock);
            _ = Meter.Rotate(_policy);
        }

        internal RangeTelemetry Meter { get; }
        internal Exception? Failure { get; init; }
        internal int Executions { get; private set; }
        internal bool Forwarded { get; private set; }
        internal long Bytes { get; private set; }

        public ValueTask<AtomicRemoveResponse> RemoveAsync(AtomicRemoveRequest request, ICacheRequestContext call, CancellationToken token)
        {
            Executions++;
            Forwarded = call is CacheRequestContext requestContext ? requestContext.Forwarded : throw new InvalidCastException();
            if (Failure != null)
                throw Failure;
            var response = new AtomicRemoveResponse { Removed = 2 };
            Bytes = request.ToByteArray().LongLength + response.ToByteArray().Length;
            return ValueTask.FromResult(response);
        }

        internal RangeDemand Finish()
        {
            _clock.Advance(RangeSamplingPolicy.Duration);
            var window = Meter.Rotate(_policy);
            return window is { Complete: true, Rows: [var row] }
                ? row
                : throw new InvalidOperationException("Expected a complete window with one owner.");
        }
    }
}
