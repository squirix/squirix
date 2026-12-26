using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks range transfer payload grant.</summary>
public sealed class RangeTransferPayloadGrantTests
{
    /// <summary>Checks that resumed export ignores later adjacent debit and new namespace.</summary>
    /// <param name="limit">Limit applied to this scenario.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(2)]
    [Arguments(0)]
    public async Task ResumeIgnoresLaterAdjacentChanges(int limit, CancellationToken token)
    {
        using var root = new TempDirectory("parallel-grants");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.RangeKeys(), harness.Physical.RawReader, harness.Cache);
        var owner = Guid.NewGuid();
        var (low, high) = RangePartitioner.Hash("left") < RangePartitioner.Hash("right") ? ("left", "right") : ("right", "left");
        var split = RangePartitioner.Hash(high);
        var left = new RangeRoute(Guid.NewGuid(), 0, split, owner, 1);
        var right = new RangeRoute(Guid.NewGuid(), split, RangeBoundaryCodec.EndOfSpace, owner, 1);
        var cluster = Guid.NewGuid();
        var first = Freeze(cluster, in left, 7);
        var second = Freeze(cluster, in right, 8);
        var grant = new RangeGrantState("cache", 1, limit, limit, limit, limit, []);
        if (limit > 0)
            grant = grant with { Keys = grant.Keys.Add(low).Add(high) };
        var image = new RangeGroupImage(cluster, owner, 1, first.Position, [left, right], [new RangeRejectionFloor(0, right.End, -1)], [], [first.Encode()])
        {
            Quota = new RangeQuotaShare(limit, limit),
            Grants = [grant],
        };
        foreach (var name in new[] { low, high })
        {
            var key = new CacheKey("cache", name);
            inventory.Set(new SlotKey(key.Namespace, key.Key), new SlotEntry<SlotValue>(SlotValue.FromText("index")), token);
            var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText(name), 11)
                .WithReplicaOrigin(new ReplicaEntryOrigin(owner, 5));
            await harness.Cache.SetEntryAsync(NewOperationId(), key, entry, null, (true, null), token);
        }

        var debited = RangeOccupiedCharges.Source(image, first);
        await using var before = new MemoryStream();
        var pin = Pin(owner, debited);
        var length = await payload.ExportAsync(first, () => pin, before, token);
        _ = await Assert.That(length).IsGreaterThan(0L);
        var adjacent = RangeOccupiedCharges.Source(
            debited with
            {
                History = [first.Encode(), second.Encode()],
                Applied = second.Position,
                Grants = [new RangeGrantState("later", 1, limit, limit, limit, 0, []), .. debited.Grants],
            },
            second);
        pin = Pin(owner, RangeGroupImage.Unpack(adjacent.Pack()));
        await using var after = new MemoryStream();
        _ = await Assert.That(await payload.ExportAsync(first, () => pin, after, token)).IsEqualTo(length);
        _ = await Assert.That(before.ToArray().AsSpan().SequenceEqual(after.ToArray())).IsTrue();
        await VerifyExportAsync(first, after, length, limit, low, token);
    }

    /// <summary>Checks that projection rejects other fence missing policy and spurious namespace.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ProjectionRequiresExactFrozenPolicy()
    {
        var owner = Guid.NewGuid();
        var route = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, owner, 1);
        var id = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), route, 0, route.End, Guid.NewGuid(), 1, 1, null, null);
        var first = new RangeTransferRecord(id, new HandoffLogPosition(7, 2), RangeTransferStep.Freeze, new HandoffLogPosition(7, 2), 0, ReplicaTargetStageDigest.Empty);
        var other = first with { Identity = id with { Attempt = Guid.NewGuid() } };
        var receiptOnly = new RangeGrantState("receipts", 1, 3, 2, 2, 1, []);
        var bytes = RangeFreezeGrant.Pack([receiptOnly], first, Namespaces("receipts"));
        _ = await Assert.That(RangeFreezeGrant.Unpack(bytes, first, Namespaces("receipts"))[0].Units).IsEqualTo(0);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((bytes, other), static input => RangeFreezeGrant.Unpack(input.bytes, input.other, Namespaces("receipts")));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((bytes, first), static input => RangeFreezeGrant.Unpack(input.bytes, input.first, Namespaces("another")));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(first, static input => RangeFreezeGrant.Pack([], input, Namespaces("receipts")));
        var empty = RangeFreezeGrant.Pack([receiptOnly], first, Namespaces());
        _ = await Assert.That(RangeFreezeGrant.Unpack(empty, first, Namespaces()).Length).IsEqualTo(0);
    }

    private static async Task VerifyExportAsync(
        RangeTransferRecord first, MemoryStream after, long length, int limit, string low, CancellationToken token)
    {
        after.Position = 0;
        var manifest = await RangeTransferChunks.SendAsync(first, after, length, static (_, _, _, _) => ValueTask.CompletedTask, token);
        var activate = first with
        {
            Step = RangeTransferStep.Activate,
            Position = new HandoffLogPosition(3, 2),
            Sequence = manifest.Count,
            Digest = manifest.Digest,
            Seal = new HandoffLogPosition(2, 2),
            Decision = new HandoffLogPosition(16, 3),
        };
        var restored = await RangeTransferPayload.ReadMetadataAsync(manifest, activate, after, token);
        _ = await Assert.That(restored.SourceGrants.Length).IsEqualTo(1);
        _ = await Assert.That(restored.SourceGrants[0]).IsEqualTo(new RangeFreezeGrant("cache", 1, limit, limit == 0 ? 0 : 1));
        _ = await Assert.That(restored.Entries["cache"].Count).IsEqualTo(1);
        _ = await Assert.That(restored.Entries["cache"][0]).IsEqualTo(low);
    }

    private static HashSet<string> Namespaces(params string[] names) => new(names, StringComparer.Ordinal);

    private static RangeTransferRecord Freeze(Guid cluster, in RangeRoute route, ulong index)
    {
        var id = new RangeTransferIdentity(cluster, Guid.NewGuid(), Guid.NewGuid(), route, route.Start, route.End, Guid.NewGuid(), 1, 1, null, null);
        return new RangeTransferRecord(id, new HandoffLogPosition(index, 2), RangeTransferStep.Freeze, new HandoffLogPosition(index, 2), 0, ReplicaTargetStageDigest.Empty);
    }

    private static RangeBatchPin Pin(Guid owner, RangeGroupImage prefix)
    {
        var index = prefix.Applied.Index;
        var status = new FollowerLogStatus(
            owner.ToString("N"),
            default,
            1,
            2,
            "a",
            index,
            2,
            index,
            index,
            FollowerLogReadiness.Ready,
            GroupMemberState.Complete)
        {
            VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
        };
        return new RangeBatchPin(prefix, status, prefix.Applied, true, false);
    }
}
