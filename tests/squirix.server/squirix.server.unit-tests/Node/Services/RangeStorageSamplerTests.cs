using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit.Logging;
using Squirix.Testing;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks range storage sampler.</summary>
public sealed class RangeStorageSamplerTests
{
    private static readonly Guid Group = Guid.NewGuid();
    private static readonly Guid First = Guid.NewGuid();
    private static readonly Guid Second = Guid.NewGuid();

    /// <summary>Checks that replacements and removals follow the owning range.</summary>
    /// <param name="backed">Whether to use backing storage.</param>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task EditsFollowOwner(bool backed, CancellationToken token)
    {
        using var store = backed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, (store, true));
        var sampler = new RangeStorageSampler(new AcorinStorageReader(cache), TimeProvider.System);
        var key = new SlotKey("a", "moved🍒");
        var state = State(RangePartitioner.Hash(key.Key));
        await cache.InsertRecoveryAsync(key, Entry("one"), token);
        var initial = await sampler.CaptureAsync(state, token);
        _ = await Assert.That(initial![0].Entries).IsEqualTo(0L);
        var row = initial[1];
        _ = await Assert.That(row.Range).IsEqualTo(Second);
        _ = await Assert.That(row.Group).IsEqualTo(Group);
        _ = await Assert.That(row.Entries).IsEqualTo(1L);

        // UTF-8 logical key bytes. Backing uses the 28-byte record header and a length-prefixed UTF-16 key.
        _ = await Assert.That(row.ResidentBytes).IsEqualTo(backed ? 10L : 13L);
        _ = await Assert.That(row.BackedBytes).IsEqualTo(backed ? 51L : 0L);
        await cache.InsertRecoveryAsync(key, Entry("longer"), token);
        var updated = (await sampler.CaptureAsync(state, token))![1];
        _ = await Assert.That(updated.BackedBytes).IsEqualTo(backed ? 54L : 0L);
        _ = await Assert.That(updated.ResidentBytes).IsEqualTo(backed ? 10L : 16L);
        _ = await Assert.That(cache.Remove(key, token)).IsTrue();
        var empty = (await sampler.CaptureAsync(state, token))![1];
        _ = await Assert.That(empty.Entries + empty.ResidentBytes + empty.BackedBytes).IsEqualTo(0L);
    }

    /// <summary>Checks that partial sweeps expire and restart on topology change.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task TopologyChangeRestartsPartialSweep(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var cache = new NodeCache<SlotValue>(clock, null, (null, true));
        var sampler = new RangeStorageSampler(new AcorinStorageReader(cache), clock, 1);
        var state = State(1UL << 63);
        for (var i = 0; i < 100; i++)
            await cache.InsertRecoveryAsync(SlotKey.Default(i.ToString(CultureInfo.InvariantCulture)), Entry("x"), token);

        await ReadFirstTwoPagesAsync();
        clock.Advance(TimeSpan.FromSeconds(21));
        await ReadFirstTwoPagesAsync();
        state = state with { Revision = 9, Ranges = state.Ranges! with { Revision = 9 } };
        await ReadFirstTwoPagesAsync();
        var rows = await sampler.CaptureAsync(state, token);
        _ = await Assert.That(rows![0].Entries + rows[1].Entries).IsEqualTo(100L);
        _ = await Assert.That(rows[0].StableMembership).IsTrue();
        _ = await Assert.That(rows[0].Started).IsEqualTo(clock.GetTimestamp());
        return;

        async Task ReadFirstTwoPagesAsync()
        {
            // The initial 16 slots and the first 64 of the next page, leaving 20 for the final pass.
            for (var i = 0; i < 2; i++)
                _ = await Assert.That(await sampler.CaptureAsync(state, token)).IsNull();
        }
    }

    /// <summary>Checks that continuous replacement bounds error without inventing an empty range.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ReplacementKeepsBoundedError(CancellationToken token)
    {
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, (null, true));
        var sampler = new RangeStorageSampler(new AcorinStorageReader(cache), TimeProvider.System, 1);
        var state = State(1);
        for (var i = 0; i < 100; i++)
            await cache.InsertRecoveryAsync(SlotKey.Default(i.ToString(CultureInfo.InvariantCulture)), Entry("x"), token);

        for (var i = 0; i < 2; i++)
        {
            _ = await Assert.That(await sampler.CaptureAsync(state, token)).IsNull();
            _ = await Assert.That(cache.Remove(SlotKey.Default(i.ToString(CultureInfo.InvariantCulture)), token)).IsTrue();
            await cache.InsertRecoveryAsync(SlotKey.Default($"new-{i}"), Entry("y"), token);
        }

        var rows = await sampler.CaptureAsync(state, token);
        _ = await Assert.That(rows![0].MembershipChanges).IsEqualTo(4L);
        _ = await Assert.That(rows[0].Entries).IsEqualTo(0L);
        _ = await Assert.That(rows[0].EmptyProven).IsFalse();
        _ = await Assert.That(rows[1].Entries).IsEqualTo(100L);
        _ = await Assert.That(rows[1].MembershipChanges).IsEqualTo(4L);
    }

    /// <summary>Checks that overlay does not invalidate an unrelated range.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task OverlayDoesNotInvalidateAnUnrelatedRange(CancellationToken token)
    {
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, (null, true));
        var sampler = new RangeStorageSampler(new AcorinStorageReader(cache), TimeProvider.System);
        var target = Guid.NewGuid();
        var other = Guid.NewGuid();
        var moving = SlotKey.Default("moving");
        var boundary = RangePartitioner.Hash(moving.Key);
        var state = State(boundary);
        var ranges = state.Ranges!;
        var overlay = new RangeCatalogOverlay(
            Second,
            1,
            Group,
            target,
            Guid.NewGuid(),
            Guid.NewGuid(),
            1,
            1,
            8,
            3,
            4,
            5,
            new string('a', 64),
            moving.Namespace,
            moving.Key);
        state = state with
        {
            Ranges = ranges with
            {
                Routes = [ranges.Routes[0] with { Owner = other }, ranges.Routes[1]],
                Metadata = ranges.Metadata with { Overlays = [overlay] },
            },
        };
        var moved = new SlotEntry<SlotValue>(SlotValue.FromText("x")) { ReplicaOrigin = new EntryOrigin(target, 1) };
        await cache.InsertRecoveryAsync(moving, moved, token);
        var rows = await sampler.CaptureAsync(state, token);
        _ = await Assert.That(rows!.Length).IsEqualTo(1);
        _ = await Assert.That(rows[0].Group).IsEqualTo(other);
        _ = await Assert.That(rows[0].EmptyProven).IsTrue();
        await cache.InsertRecoveryAsync(moving, new SlotEntry<SlotValue>(moved.Value) { ReplicaOrigin = new EntryOrigin(other, 2) }, token);
        _ = await Assert.That(await sampler.CaptureAsync(state, token)).IsNull();
    }

    /// <summary>Checks that foreign copy cannot be counted as local demand.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ForeignCopyCannotBeCountedAsLocalDemand(CancellationToken token)
    {
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, (null, true));
        var sampler = new RangeStorageSampler(new AcorinStorageReader(cache), TimeProvider.System);
        var foreign = new SlotEntry<SlotValue>(SlotValue.FromText("x")) { ReplicaOrigin = new EntryOrigin(Guid.NewGuid(), 1) };
        await cache.InsertRecoveryAsync(SlotKey.Default("key"), foreign, token);
        _ = await Assert.That(await sampler.CaptureAsync(State(1UL << 63), token)).IsNull();
    }

    private static SlotEntry<SlotValue> Entry(string text) =>
        new(SlotValue.FromText(text)) { ReplicaOrigin = new EntryOrigin(Group, 1) };

    private static CatalogCheckpoint State(ulong boundary) => new(Guid.NewGuid(), 8, null)
    {
        Ranges = new RangeCatalogState(
            8,
            [new RangeRoute(First, 0, boundary, Group, 1), new RangeRoute(Second, boundary, RangeBoundaryCodec.EndOfSpace, Group, 1)],
            new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])),
    };
}
