using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed class RangeTransferPayloadGrantTests
{
    [Test]
    [Arguments(2)]
    [Arguments(0)]
    public async Task ResumedExportIgnoresLaterAdjacentDebitAndNewNamespace(int limit, CancellationToken token)
    {
        using var root = new TempDirectory("parallel-grants");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var inventory = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(inventory.Inventory, harness.Physical.RawReader, harness.Cache);
        var owner = Guid.NewGuid();
        var (low, high) = RangePartitioner.Hash("left") < RangePartitioner.Hash("right") ? ("left", "right") : ("right", "left");
        var split = RangePartitioner.Hash(high);
        var left = new RangeRoute(Guid.NewGuid(), 0, split, owner, 1);
        var right = new RangeRoute(Guid.NewGuid(), split, RangeBoundaryCodec.EndOfSpace, owner, 1);
        var cluster = Guid.NewGuid();
        var first = Freeze(left, 7);
        var second = Freeze(right, 8);
        var grant = new RangeGrantState("cache", 1, limit, limit, limit, limit, []);
        if (limit > 0)
            grant = grant with { Keys = grant.Keys.Add(low).Add(high) };
        var image = new RangeGroupImage(cluster, owner, 1, first.Position, [left, right], [new(0, right.End, -1)], [], [first.Encode()])
        {
            Quota = new(limit, limit), Grants = [grant],
        };
        foreach (var name in new[] { low, high })
        {
            var key = new CacheKey("cache", name);
            inventory.Set(new SlotKey(key.Namespace, key.Key), new SlotEntry<SlotValue>(SlotValue.FromText("index")), token);
            var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromText(name), 11, null)
                .WithReplicaOrigin(new ReplicaEntryOrigin(owner, 5));
            await harness.Cache.SetEntryAsync(NewOperationId(), key, entry, null, (true, null), token);
        }

        var debited = RangeOccupiedCharges.Source(image, first);
        using var before = new MemoryStream();
        var pin = Pin(debited);
        var length = await payload.ExportAsync(first, () => pin, before, token);
        _ = await Assert.That(length).IsGreaterThan(0L);
        var adjacent = RangeOccupiedCharges.Source(debited with
        {
            History = [first.Encode(), second.Encode()], Applied = second.Position,
            Grants = [new("later", 1, limit, limit, limit, 0, []), .. debited.Grants],
        }, second);
        pin = Pin(RangeGroupImage.Unpack(adjacent.Pack()));
        using var after = new MemoryStream();
        _ = await Assert.That(await payload.ExportAsync(first, () => pin, after, token)).IsEqualTo(length);
        _ = await Assert.That(before.ToArray().AsSpan().SequenceEqual(after.ToArray())).IsTrue();
        after.Position = 0;
        var manifest = await RangeTransferChunks.SendAsync(first, after, length, static (_, _, _, _) => ValueTask.CompletedTask, token);
        var activate = first with
        {
            Step = RangeTransferStep.Activate, Position = new(3, 2), Sequence = manifest.Count,
            Digest = manifest.Digest, Seal = new(2, 2), Decision = new(16, 3),
        };
        var restored = await RangeTransferPayload.ReadMetadataAsync(manifest, activate, after, token);
        _ = await Assert.That(restored.SourceGrants.Length).IsEqualTo(1);
        _ = await Assert.That(restored.SourceGrants[0]).IsEqualTo(new RangeFreezeGrant("cache", 1, limit, limit == 0 ? 0 : 1));
        _ = await Assert.That(restored.Entries["cache"].Count).IsEqualTo(1);
        _ = await Assert.That(restored.Entries["cache"][0]).IsEqualTo(low);

        RangeTransferRecord Freeze(RangeRoute route, ulong index)
        {
            var id = new RangeTransferIdentity(cluster, Guid.NewGuid(), Guid.NewGuid(), route, route.Start, route.End, Guid.NewGuid(), 1, 1, null, null);
            return new RangeTransferRecord(id, new(index, 2), RangeTransferStep.Freeze, new(index, 2), 0, ReplicaTargetStageDigest.Empty);
        }

        RangeBatchPin Pin(RangeGroupImage prefix)
        {
            var index = prefix.Applied.Index;
            var status = new FollowerLogStatus(owner.ToString("N"), default, 1, 2, "a", index, 2, index, index,
                FollowerLogReadiness.Ready, GroupMemberState.Complete)
            {
                VotingConfiguration = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7)),
            };
            return new RangeBatchPin(prefix, status, prefix.Applied, true, false);
        }
    }

    [Test]
    public async Task ProjectionRejectsOtherFenceMissingPolicyAndSpuriousNamespace()
    {
        var owner = Guid.NewGuid();
        var route = new RangeRoute(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, owner, 1);
        var id = new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), route, 0, route.End, Guid.NewGuid(), 1, 1, null, null);
        var first = new RangeTransferRecord(id, new(7, 2), RangeTransferStep.Freeze, new(7, 2), 0, ReplicaTargetStageDigest.Empty);
        var other = first with { Identity = id with { Attempt = Guid.NewGuid() } };
        var receiptOnly = new RangeGrantState("receipts", 1, 3, 2, 2, 1, []);
        var bytes = RangeFreezeGrant.Pack([receiptOnly], first, ["receipts"]);
        _ = await Assert.That(RangeFreezeGrant.Unpack(bytes, first, ["receipts"])[0].Units).IsEqualTo(0);
        _ = await Assert.That(() => RangeFreezeGrant.Unpack(bytes, other, ["receipts"])).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeFreezeGrant.Unpack(bytes, first, ["another"])).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeFreezeGrant.Pack([], first, ["receipts"])).Throws<InvalidDataException>();
        var empty = RangeFreezeGrant.Pack([receiptOnly], first, []);
        _ = await Assert.That(RangeFreezeGrant.Unpack(empty, first, []).Length).IsEqualTo(0);
    }
}
