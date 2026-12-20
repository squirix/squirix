using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed partial class RangeParticipantTests
{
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
        _ = await Assert.That(install.IsCurrent()).IsFalse();
        catalog = pending with { Ranges = ranges with { Routes = [Child], Metadata = ranges.Metadata with { Decisions = [] } } };
        _ = await Assert.That(install.IsCurrent()).IsFalse();
    }
}
