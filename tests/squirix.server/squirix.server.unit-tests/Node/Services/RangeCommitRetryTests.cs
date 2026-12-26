using System;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Range retries use applied evidence even when the local idempotency table lacks the transferred operation.</summary>
public sealed class RangeCommitRetryTests
{
    private static readonly DateTimeOffset Now = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
    private static readonly string Operation = Guid.CreateVersion7(Now).ToString("N");
    private static readonly byte[] Fingerprint = [.. "request"u8];
    private static readonly Guid Target = Guid.NewGuid();
    private static readonly RangeRoute Parent = new(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Guid.NewGuid(), 1);
    private static readonly RangeTransferIdentity Identity = new(
        Guid.NewGuid(),
        Guid.NewGuid(),
        Guid.NewGuid(),
        Parent,
        0,
        Parent.End,
        Target,
        1,
        1,
        null,
        null);

    /// <summary>A transferred receipt beats the floor even when the original log index exceeds the destination tail.</summary>
    [Test]
    public async Task ImportedOutcomeIsExactAfterRestart()
    {
        var seal = new RangeTransferRecord(
            Identity,
            new HandoffLogPosition(1, 1),
            RangeTransferStep.Seal,
            new HandoffLogPosition(90, 8),
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new HandoffLogPosition(1, 1));
        var activation = seal with { Position = new HandoffLogPosition(2, 1), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(80, 4) };
        var image = Image() with
        {
            History = [seal.Encode(), activation.Encode()],
            Grants = [new RangeGrantState("cache", 1, 20, 2, 2, 1, [])],
        };
        var receipt = new GroupIdempotencyRecord(
            "cache",
            Operation,
            Fingerprint,
            System.Text.Encoding.UTF8.GetBytes("outcome"),
            GroupRecordKind.UserMutation,
            Now.UtcDateTime,
            Now.UtcDateTime,
            89,
            8)
        { RoutingKey = System.Text.Encoding.UTF8.GetBytes("same") };
        var payload = new RangeTransferPayloadResult(
            [receipt],
            [new RangeRejectionFloor(0, Parent.End, Now.ToUnixTimeMilliseconds())],
            [new RangeFreezeGrant("cache", 1, 20, 0)]);
        var imported = RangePayloadEffects.Import(image, activation, payload);
        var recovered = RangeGroupImage.Unpack(imported.Pack());
        var request = Request("same", Fingerprint);
        _ = await Assert.That(request.LookupRange(recovered, Now.AddDays(1), out var result)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(result.OutcomePayload.Span.SequenceEqual(receipt.OutcomePayload.Span)).IsTrue();
        _ = await Assert.That(Request("same", [9]).LookupRange(recovered, Now, out _)).IsEqualTo(GroupIdempotencyLookup.Mismatch);
        _ = await Assert.That(Request("other", Fingerprint).LookupRange(recovered, Now, out _)).IsEqualTo(GroupIdempotencyLookup.Mismatch);
        var unresolved = recovered with { Receipts = [receipt with { ResolvedUtc = null }] };
        _ = await Assert.That(request.LookupRange(unresolved, Now, out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
    }

    /// <summary>A slot collision cannot merge independent range histories. Missing coverage or an expired window refuses admission.</summary>
    [Test]
    public async Task MissingOutcomeUsesExactHashInterval()
    {
        const string first = "{tag}one";
        const string second = "{tag}two";
        _ = await Assert.That(RedisHashSlot.GetSlot(first)).IsEqualTo(RedisHashSlot.GetSlot(second));
        var a = RangePartitioner.Hash(first);
        var b = RangePartitioner.Hash(second);
        _ = await Assert.That(a == b).IsFalse();
        var boundary = Math.Max(a, b);
        var image = Image() with { Floors = [new RangeRejectionFloor(0, boundary, Now.ToUnixTimeMilliseconds()), new RangeRejectionFloor(boundary, Parent.End, -1)] };
        var blocked = Request(a < b ? first : second, Fingerprint);
        var fresh = Request(a < b ? second : first, Fingerprint);
        _ = await Assert.That(blocked.LookupRange(image, Now, out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        _ = await Assert.That(fresh.LookupRange(image, Now, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That(fresh.LookupRange(image with { Floors = [] }, Now, out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        _ = await Assert.That(fresh.LookupRange(image, Now.AddDays(1), out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        var skewed = Now.AddMinutes(5);
        _ = await Assert.That(fresh.LookupRange(image, skewed, out _, out var outside)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        _ = await Assert.That(outside).IsTrue();
        _ = await Assert.That(blocked.LookupRange(image, skewed, out _, out outside)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        _ = await Assert.That(outside).IsFalse();
        _ = await Assert.That(fresh.LookupRange(image with { Floors = [] }, skewed, out _, out outside)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        _ = await Assert.That(outside).IsFalse();
    }

    private static RangeGroupImage Image() => new(Identity.Cluster, Target, 1, new HandoffLogPosition(2, 1), [], [new RangeRejectionFloor(0, Parent.End, -1)], [], []);

    private static ReplicaStateCommitRequest<byte[]> Request(string key, byte[] fingerprint) =>
        new(
            ("cache", Operation, key),
            fingerprint,
            static value => value,
            static (_, _, _, _) => throw new InvalidOperationException("Receipt replay must not prepare a mutation."));
}
