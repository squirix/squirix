using System;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests.Cluster;

/// <summary>Verifies distributed read renewal identities across routing changes.</summary>
public sealed class DistributedGetIdentityTests
{
    /// <summary>A gateway retry reads current bytes while an explicit duplicate keeps its receipt.</summary>
    [Test]
    public async Task GatewayReadRenewsImplicitIdentity()
    {
        var wire = new GetDistributedAsyncRequest { CacheName = "cache", Key = "sliding" };
        var first = Encode(wire, null);
        var next = Encode(wire, null);
        _ = await Assert.That(Guid.TryParseExact(first.OperationId, "N", out _)).IsTrue();
        _ = await Assert.That(Guid.TryParseExact(next.OperationId, "N", out _)).IsTrue();
        _ = await Assert.That(next.OperationId).IsNotEqualTo(first.OperationId);
        wire.OperationId = first.OperationId;
        _ = await Assert.That(Encode(wire, null).OperationId).IsEqualTo(first.OperationId);
    }

    /// <summary>Checks identity reuse on redirection and renewal for the next read.</summary>
    [Test]
    public async Task RedirectKeepsRenewalIdentityAcrossTerms()
    {
        var wire = new GetDistributedAsyncRequest { CacheName = "cache", Key = "sliding" };
        var hint = new ClusterDirectHint(Guid.NewGuid().ToString("N"), 1, 2)
        {
            Range = new NativeRangeStamp(Guid.NewGuid(), Guid.NewGuid(), 1, Guid.Empty, 17),
        };
        var first = Encode(wire, hint);
        var retry = Encode(wire, hint with { Term = 3 });
        var next = Encode(new GetDistributedAsyncRequest { CacheName = wire.CacheName, Key = wire.Key }, hint);
        _ = await Assert.That(Guid.TryParseExact(first.OperationId, "N", out _)).IsTrue();
        _ = await Assert.That(retry.OperationId).IsEqualTo(first.OperationId);
        _ = await Assert.That(next.OperationId).IsNotEqualTo(first.OperationId);
        _ = await Assert.That(BinaryClientProtocol.RequiresConfirmedOutcome(BinaryOperation.GetDistributed, true, true)).IsTrue();
    }

    private static GetDistributedAsyncRequest Encode(GetDistributedAsyncRequest wire, ClusterDirectHint? hint)
    {
        var request = BinaryClientProtocol.PrepareRequest(BinaryOperation.GetDistributed, wire, true, direct: hint);
        var frame = new byte[Frames.RequestBytes + request.Size];
        request.WriteTo(frame, 1);
        ReadOnlyMemory<byte> payload = frame.AsMemory(Frames.RequestBytes);
        if ((request.Control & Frames.TracedRequest) != 0)
            payload = BinaryTracedRequest.Parser.ParseFrom(payload.Span).Payload;

        if (hint == null)
            return GetDistributedAsyncRequest.Parser.ParseFrom(payload.Span);

        var direct = ClusterDirectCall.Parser.ParseFrom(payload.Span);
        return GetDistributedAsyncRequest.Parser.ParseFrom(direct.Body.Span);
    }
}
