using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Mocks;
using TUnit.Mocks.Generated;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
{
    /// <summary>A deleted row absent from a target snapshot cannot survive the physical wipe on a shared voter.</summary>
    [Test]
    public async Task EmptyTargetReseedRequiresSourceFence(CancellationToken token)
    {
        using var root = new TempDirectory("range-reseed-absence");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var cache = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(cache.Inventory, harness.Physical.RawReader, harness.Cache);
        var key = new CacheKey("cache", "old");
        var prior = new NodeCacheEntry<StoredValue>(StoredValue.FromText("deleted"), 1, null)
        {
            ReplicaOrigin = new ReplicaEntryOrigin(Source.GroupId, 1),
        };
        cache.Set(new SlotKey(key.Namespace, key.Key), new SlotEntry<SlotValue>(SlotValue.FromText("old")), token);
        await harness.Cache.SetEntryAsync(Guid.NewGuid().ToString("N"), key, prior, null, (true, null), token);
        var seal = new RangeTransferRecord(Identity, new(3, 2), RangeTransferStep.Seal, Cut, 1,
            ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash("payload"u8)), Seal: new(3, 2));
        var activate = seal with { Position = new(4, 2), Step = RangeTransferStep.Activate, Decision = new(8, 3) };
        var publish = activate with { Position = new(5, 2), Step = RangeTransferStep.Publish, Publication = new(10, 3) };
        var decision = new RangeDecision(Change, 6, Cut, seal.Position, seal.Digest, 8, false, activate.Position,
            10, new(3, 2), 11, 3, 3);
        var image = Image(Target) with
        {
            Owned = [Child], Applied = new(6, 2), Floors = [new(0, Child.End, 4)],
            History = [seal.Encode(), activate.Encode(), publish.Encode()], SummarizedAttempts = [Identity.Attempt],
        };
        var install = new RangeInstall(image, () => Catalog(decision) with { Revision = 11 }, payload);
        _ = await Assert.That(await install.PrepareAsync(static (_, _) => throw new ReplicaUnseededException(), token)).IsFalse();
        _ = await Assert.That(payload.CurrentOrigin(key)).IsEqualTo(prior.ReplicaOrigin);
        _ = await Assert.That(await install.PrepareAsync((record, _) =>
        {
            if (record.Identity != activate.Identity || record.Position != activate.Position || record.Freeze != Cut)
                throw new InvalidDataException("Incorrect activation.");
            return Task.CompletedTask;
        }, token)).IsTrue();
        var locator = INodeLocator.Mock(MockBehavior.Strict);
        var entries = new ReplicaGroupEntries(harness.Physical, locator.Object, cache.Inventory, harness.Physical.RawReader);
        await foreach (var row in install.Walk(entries))
            await install.RemoveAsync(row);
        _ = await Assert.That(payload.CurrentOrigin(key)).IsNull();
    }

    /// <summary>A range reseed must not erase a later generation or cross an outstanding transfer.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task InstallChecksPhysicalOwnershipAndCatalog(CancellationToken token)
    {
        using var root = new TempDirectory("range-reseed");
        await using var journal = await StallableJournal.CreateAsync(root, false, token);
        var harness = new FusedWriteHarness(root, journal);
        var cache = new NodeCache<SlotValue>(harness.Clock, null, (null, true));
        var payload = new RangeTransferPayload(cache.Inventory, harness.Physical.RawReader, harness.Cache);
        var pending = Catalog(new RangeDecision(Change, 6));
        var ranges = pending.Ranges!;
        var catalog = pending with { Ranges = ranges with { Metadata = ranges.Metadata with { Decisions = [] } } };
        var image = Image(Source);
        var install = new RangeInstall(image, () => catalog, payload);
        _ = await Assert.That(install.IsCurrent()).IsTrue();
        var key = new CacheKey("cache", "old");
        var origin = new ReplicaEntryOrigin(Source.GroupId, 1);
        install.RequireWritable(key, origin);
        _ = await Assert.That(install.Covers(key, new ReplicaEntryOrigin(Source.GroupId, 2))).IsFalse();
        _ = await Assert.That(install.Covers(key, new ReplicaEntryOrigin(Target.GroupId, 1))).IsFalse();
        var newer = new NodeCacheEntry<StoredValue>(StoredValue.FromText("new"), 1, null)
        {
            ReplicaOrigin = new ReplicaEntryOrigin(Target.GroupId, 2),
        };
        await harness.Cache.SetEntryAsync(Guid.NewGuid().ToString("N"), key, newer, null, (true, null), token);
        _ = await Assert.That(() => install.RequireWritable(key, origin)).Throws<InvalidDataException>();
        await install.RemoveAsync(key);
        _ = await Assert.That(payload.CurrentOrigin(key)).IsEqualTo(newer.ReplicaOrigin);
        catalog = pending;
        _ = await Assert.That(install.IsCurrent()).IsTrue();
        catalog = Catalog(new RangeDecision(Change, 6, Decision: 8, DecisionTerm: 3));
        _ = await Assert.That(install.IsCurrent()).IsFalse();
        catalog = pending with { Ranges = ranges with { Routes = [Child], Metadata = ranges.Metadata with { Decisions = [] } } };
        _ = await Assert.That(install.IsCurrent()).IsFalse();
    }
}
