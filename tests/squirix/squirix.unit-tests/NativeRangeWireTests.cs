using System;
using System.Buffers;
using System.IO;
using System.Runtime.CompilerServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Internal.Cluster.Reliability;
using Squirix.Internal.Cluster.Transport;
using Squirix.Networking.Scurry;
using Squirix.TestKit;
using Squirix.Transport;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Only native calls and redirects bound to a range may cross the SDK wire boundary.</summary>
public sealed class NativeRangeWireTests
{
    private const string Group = "00000000000000000000000000000001";
    private const string Address = "https://localhost:55812/";
    private const string Key = "key{tag}";

    /// <summary>A complete legacy request with a valid operation body cannot bypass range validation.</summary>
    [Test]
    public void RejectsLegacyDirectCall()
    {
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Byte(1);
        writer.UInt32(Unsafe.BitCast<BinaryOperation, uint>(BinaryOperation.GetDistributed));
        WriteLegacyHint(ref writer);
        writer.Raw(Request().ToByteArray());
        _ = ExceptionAssert.For<InvalidDataException>().Throws(
            buffer.WrittenMemory,
            static frame => _ = ClusterDirectCall.Parser.ParseFrom(frame.Span));
    }

    /// <summary>Missing coordinates cannot implicitly downgrade either message to v1.</summary>
    [Test]
    public void RejectsMissingRangeOnEncode()
    {
        var hint = new ClusterDirectHint(Group, 3, 4);
        var call = new ClusterDirectCall { Operation = BinaryOperation.GetDistributed, Hint = hint, PayloadMessage = Request() };
        var redirect = new ClusterNativeRedirect { Hint = hint, Address = Address };
        _ = ExceptionAssert.For<InvalidDataException>().Throws(call, static value => _ = value.ToByteArray());
        _ = ExceptionAssert.For<InvalidDataException>().Throws(redirect, static value => _ = value.ToByteArray());
    }

    /// <summary>A legacy redirect in a normal error reply must neither retarget a call nor trigger transport retries.</summary>
    /// <param name="slot">An endpoint of the former slot space.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(0U)]
    [Arguments(16383U)]
    public async Task LegacyRedirectStopsRetries(uint slot, CancellationToken token)
    {
        var frame = LegacyRedirect(slot);
        _ = ExceptionAssert.For<InvalidDataException>().Throws(frame, static bytes => _ = ClusterNativeRedirect.Parser.ParseFrom(bytes));
        var failure = DecodeFailure(frame);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(CacheTransportStatusCode.DataLoss);
        _ = await Assert.That(failure.Status.Redirect).IsNull();
        _ = await Assert.That(failure.Status.IsRouteRefusal).IsFalse();

        await using var policy = new CallPolicy(TimeProvider.System, TimeSpan.FromSeconds(1), 3, TimeSpan.Zero, TimeSpan.Zero);
        var attempts = 0;
        var call = policy.ExecuteAsync(
            (error, _) => ++attempts == 1 ? ValueTask.FromException<int>(error) : ValueTask.FromResult(42),
            failure,
            token);
        var caught = await AsyncAssert.ThrowsAsync<SquirixTransportException, int>(call, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(caught.StatusCode).IsEqualTo(CacheTransportStatusCode.DataLoss);
        _ = await Assert.That(attempts).IsEqualTo(1);
    }

    /// <summary>Preserve the full range identity, attempt and clear revision in both directions.</summary>
    /// <param name="asking">Whether the route identifies a published handoff batch.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RoundTripsRangeCoordinates(bool asking)
    {
        const byte Version = 2;
        var hint = new ClusterDirectHint(Group, 3, 4, asking)
        {
            Range = new NativeRangeStamp(Guid.NewGuid(), Guid.NewGuid(), 5, asking ? Guid.NewGuid() : Guid.Empty, RangePartitioner.Hash(Key))
            {
                ClearRevision = 7,
            },
        };
        var request = Request();
        var call = new ClusterDirectCall { Operation = BinaryOperation.GetDistributed, Hint = hint, PayloadMessage = request };
        var encoded = call.ToByteArray();
        _ = await Assert.That(encoded[0]).IsEqualTo(Version);
        var parsed = ClusterDirectCall.Parser.ParseFrom(encoded);
        _ = await Assert.That(parsed.Operation).IsEqualTo(call.Operation);
        _ = await Assert.That(parsed.Hint).IsEqualTo(hint);
        _ = await Assert.That(parsed.Body.Span.SequenceEqual(request.ToByteArray())).IsTrue();

        var redirect = new ClusterNativeRedirect { Hint = hint, Address = Address };
        var frame = redirect.ToByteArray();
        _ = await Assert.That(frame[0]).IsEqualTo(Version);
        var failure = DecodeFailure(frame);
        _ = await Assert.That(failure.StatusCode).IsEqualTo(CacheTransportStatusCode.FailedPrecondition);
        _ = await Assert.That(failure.Status.Redirect!.Hint).IsEqualTo(hint);
        _ = await Assert.That(failure.Status.Redirect.Address).IsEqualTo(Address);
    }

    private static GetDistributedAsyncRequest Request() => new()
    {
        CacheName = "cache",
        Key = NativeRangeWireTests.Key,
        OperationId = "019f185fa20070008000000000000001",
    };

    private static void WriteLegacyHint(ref WireWriter writer)
    {
        writer.Text(Group);
        writer.Unsigned(3);
        writer.Unsigned(4);
        writer.Boolean(false);
    }

    private static byte[] LegacyRedirect(uint slot)
    {
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Byte(1);
        writer.UInt32(slot);
        WriteLegacyHint(ref writer);
        writer.Text(Address);
        return [.. buffer.WrittenSpan];
    }

    private static SquirixTransportException DecodeFailure(byte[] frame)
    {
        var error = new BinaryCallError { Detail = ClusterNativeRedirect.Detail };
        error.Trailers.Add(new BinaryCallError.Types.Trailer { Key = ClusterNativeRedirect.Trailer, Binary = frame });
        var status = Unsafe.BitCast<CacheTransportStatusCode, int>(CacheTransportStatusCode.FailedPrecondition);
        return BinaryClientProtocol.ParseReply(GetDistributedAsyncResponse.Parser, status, error.ToByteArray()).Failure!;
    }
}
