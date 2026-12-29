using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.Utils;
using Squirix.Testing;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Compares real handoff inventory with an independent model of applied records.</summary>
public sealed class RangeInventoryConformanceTests
{
    /// <summary>Independent XXH3 vectors include composed and decomposed Unicode keys.</summary>
    private const ulong FirstHash = 0xDC0BA6F9447885A8UL;

    private const string FirstKey = "e\u0301";
    private const ulong OtherHash = 0x78AF5F94892F3950UL;
    private const string OtherKey = "abc";
    private const ulong SecondHash = 0xF7940A006CF10CB3UL;
    private const string SecondKey = "é";
    private static readonly UInt128 End = (UInt128)SecondHash + 1;

    /// <summary>Checks range order against fixed XXH3 vectors and physical enumeration through replay.</summary>
    /// <param name="backed">Whether to use Acorin payload storage.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RangeInventoryMatchesAppliedRecords(bool backed, CancellationToken token)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var payloads = backed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var node = new NodeCache<SlotValue>(clock, null, (payloads, true), expiry: DeadlineAuthority.CommittedRecords);
        ICacheOwner<StoredValue> cache = new AcorinCacheAdapter<StoredValue>(node, clock, payloads);
        var applied = new RequestCacheAdapter<StoredValue>(cache);
        var deadline = clock.GetUtcNow().AddSeconds(2).UtcDateTime.Ticks;
        var first = new RangeInventoryTraceEntry(0, "alpha", "abc", 10, 1, deadline);
        var sibling = first with { Namespace = "beta", Value = 20, Deadline = 0 };
        var tagged = sibling with { Key = "{a}", Value = 30 };
        var literal = sibling with { Key = "a", Value = 40 };
        await ApplyWriteAsync(applied, literal, 1, token);
        await ApplyWriteAsync(applied, sibling, 2, token);
        await ApplyWriteAsync(applied, tagged, 3, token);
        await ApplyWriteAsync(applied, first, 4, token);
        await VerifyRangesAsync(node.Inventory, cache, [first, sibling, tagged, literal], token);
        tagged = tagged with { Value = 31, Version = 2 };
        await ApplyWriteAsync(applied, tagged, 5, token);
        RangeInventoryTraceEntry[] checkpoint = [first, sibling, tagged, literal];
        await VerifyRangesAsync(node.Inventory, cache, checkpoint, token);
        var image = new List<RangeInventoryTraceEntry>();
        await foreach (var (key, entry) in cache.EnumerateLiveAsync(token))
            image.Add(new RangeInventoryTraceEntry(0, key.Namespace, key.Key, entry.Value.Integer, entry.Version, entry.ExpiresUtc?.Ticks ?? 0));

        clock.Advance(TimeSpan.FromSeconds(3));
        await VerifyRangesAsync(node.Inventory, cache, checkpoint, token);
        await ApplyDeleteAsync(applied, sibling, 6, token);
        await VerifyRangesAsync(node.Inventory, cache, [first, tagged, literal], token);
        await ApplyDeleteAsync(applied, first, 7, token);
        await VerifyRangesAsync(node.Inventory, cache, [tagged, literal], token);

        using var restoredPayloads = backed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var restored = new NodeCache<SlotValue>(clock, null, (restoredPayloads, true), expiry: DeadlineAuthority.CommittedRecords);
        ICacheOwner<StoredValue> restarted = new AcorinCacheAdapter<StoredValue>(restored, clock, restoredPayloads);
        foreach (var row in image)
            await RestoreAsync(restarted, row, token);

        await VerifyRangesAsync(restored.Inventory, restarted, checkpoint, token);
        var replay = new RequestCacheAdapter<StoredValue>(restarted);
        await ApplyDeleteAsync(replay, sibling, 6, token);
        await ApplyDeleteAsync(replay, first, 7, token);
        await VerifyRangesAsync(restored.Inventory, restarted, [tagged, literal], token);
    }

    /// <summary>Snapshot replacement preserves namespace, route and applied-index filtering even for absent keys.</summary>
    [Test]
    public async Task RangeTraceKeepsReceiptsForAbsentKeys()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var now = clock.GetUtcNow().UtcDateTime;
        var state = new GroupIdempotencyState(16, TimeSpan.MaxValue, clock);
        var same = Receipt("retained-remove", FirstKey, 2, now);
        var later = Receipt("later", SecondKey, 5, now);
        var outside = Receipt("outside", OtherKey, 3, now);
        state.RestoreFromSnapshot([same, later, outside], now, []);
        var actual = Select(3, FirstHash, End);
        _ = await Assert.That(actual.Count).IsEqualTo(1);
        _ = await Assert.That((actual[0].OperationId, actual[0].LogIndex)).IsEqualTo(("retained-remove", 2UL));
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(actual[0].OutcomePayload)).IsTrue();
        _ = await Assert.That(Select(5, FirstHash, End).Count).IsEqualTo(2);
        state.RestoreFromSnapshot([Receipt("replacement", SecondKey, 6, now), outside], now, []);
        var rebuilt = Select(6, FirstHash, End);
        _ = await Assert.That(rebuilt.Count).IsEqualTo(1);
        _ = await Assert.That(rebuilt[0].OperationId).IsEqualTo("replacement");
        _ = await Assert.That(Select(6, 0, FirstHash)[0].OperationId).IsEqualTo("outside");
        return;

        List<GroupIdempotencyRecord> Select(ulong through, ulong start, UInt128 end)
        {
            var route = new RangeRoute(Guid.NewGuid(), start, end, Guid.NewGuid(), 1);
            var bounds = new RangeBatchFrontier.Bounds(
                new RangeTransferIdentity(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), route, start, end, Guid.NewGuid(), 1, 1, null, null));

            var selected = new List<GroupIdempotencyRecord>();
            foreach (var receipt in state.ExportResolved(out _, through))
            {
                if (bounds.Contains(RangeBatchFrontier.ReceiptPosition(in receipt)))
                    selected.Add(receipt);
            }

            return selected;
        }
    }

    /// <summary>Indexed traversal and fallback agree with the model through apply and cold restoration.</summary>
    /// <param name="indexed">Whether the resident range index is active.</param>
    /// <param name="keyed">Whether to split values over Acorin groups.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(true, false)]
    [Arguments(false, false)]
    [Arguments(true, true)]
    [Arguments(false, true)]
    public async Task ServerInventoryTraceMatchesModel(bool indexed, bool keyed, CancellationToken token)
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        using var payloads = keyed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var (cache, inventory) = NewCache(clock, indexed, payloads);
        var applied = new RequestCacheAdapter<StoredValue>(cache);
        var model = new RangeInventoryTrace();
        var deadline = clock.GetUtcNow().AddSeconds(2).UtcDateTime.Ticks;
        var a = new RangeInventoryTraceEntry(FirstHash, "alpha", FirstKey, 10, 1, deadline);
        var b = new RangeInventoryTraceEntry(FirstHash, "beta", FirstKey, 20, 1, 0);
        var c = new RangeInventoryTraceEntry(SecondHash, "alpha", SecondKey, 30, 1, 0);
        var outside = new RangeInventoryTraceEntry(OtherHash, "alpha", OtherKey, 90, 1, 0);
        await ApplyAndVerifyAsync((cache, inventory, applied, model), a, 1, "first write", token);
        await ApplyAndVerifyAsync((cache, inventory, applied, model), b, 2, "same key in another namespace", token);
        await ApplyAndVerifyAsync((cache, inventory, applied, model), c, 3, "second key in the selected range", token);
        await ApplyWriteAsync(applied, outside, 4, token);
        model.Apply(outside);
        await VerifyImageAsync(cache, inventory, model, "initial", token);

        var newer = c with { Value = 31, Version = 2 };
        await ApplyWriteAsync(applied, newer, 5, token);
        model.Apply(newer);
        var checkpoint = await CaptureAsync(cache, inventory, token);
        _ = await Assert.That(model.Accepts(FirstHash, End, checkpoint)).IsTrue().Because("overwrite before recovery");
        VerifyNegativeControls(model, checkpoint);

        clock.Advance(TimeSpan.FromSeconds(3));
        await VerifyImageAsync(cache, inventory, model, "elapsed deadline before committed expiry", token);
        await ApplyDeleteAsync(applied, b, 6, token);
        model.Remove(b.Hash, b.Namespace, b.Key);
        await VerifyImageAsync(cache, inventory, model, "delete in one namespace", token);
        await ApplyDeleteAsync(applied, a, 7, token);
        model.Remove(a.Hash, a.Namespace, a.Key);
        await VerifyImageAsync(cache, inventory, model, "remove and committed expiry", token);

        using var restartedPayloads = keyed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        var (restarted, restoredInventory) = NewCache(clock, indexed, restartedPayloads);
        foreach (var row in checkpoint)
            await RestoreAsync(restarted, row, token);

        var replay = new RequestCacheAdapter<StoredValue>(restarted);
        await ApplyDeleteAsync(replay, b, 6, token);
        await ApplyDeleteAsync(replay, a, 7, token);
        await VerifyImageAsync(restarted, restoredInventory, model, "restored image and committed suffix", token);
    }

    private static async Task ApplyAndVerifyAsync(
        (ICacheOwner<StoredValue> Physical, NodeCache<SlotValue>.InventoryTraversal? Inventory, IRequestCache<StoredValue> Client, RangeInventoryTrace Model) context,
        RangeInventoryTraceEntry row,
        ulong index,
        string checkpoint,
        CancellationToken token)
    {
        await ApplyWriteAsync(context.Client, row, index, token);
        context.Model.Apply(row);
        await VerifyImageAsync(context.Physical, context.Inventory, context.Model, checkpoint, token);
    }

    private static Task ApplyDeleteAsync(IRequestCache<StoredValue> cache, RangeInventoryTraceEntry row, ulong index, CancellationToken token)
    {
        var request = Record(row, index, row.Deadline != 0 ? ReplicaMutationKinds.Expire : ReplicaMutationKinds.Remove);
        return ReplicaCacheApplier.ApplyAsync(cache, in request, token);
    }

    private static Task ApplyWriteAsync(IRequestCache<StoredValue> cache, RangeInventoryTraceEntry row, ulong index, CancellationToken token)
    {
        var entry = MakeEntry(row);
        var request = Record(row, index, ReplicaMutationKinds.Set) with
        {
            MutationPayload = ReplicaCacheApplier.EncodeEntry(entry),
            OutcomePayload = ReplicaOutcomeCodec.Applied,
        };
        return ReplicaCacheApplier.ApplyAsync(cache, in request, token);
    }

    private static async Task<RangeInventoryTraceEntry[]> CaptureAsync(ICacheOwner<StoredValue> cache, NodeCache<SlotValue>.InventoryTraversal? inventory, CancellationToken token)
    {
        var rows = new List<RangeInventoryTraceEntry>();
        if (inventory != null)
        {
            await foreach (var key in inventory.EnumerateRangeKeysAsync(FirstHash, End, true, token))
                Add(new CacheKey(key.Namespace, key.Key));
        }
        else
        {
            await foreach (var key in cache.EnumerateLiveKeysAsync(token, true))
            {
                var hash = RangePartitioner.Hash(key.Key);
                if (hash >= FirstHash && hash < End)
                    Add(key);
            }
        }

        return [.. rows];

        void Add(CacheKey key)
        {
            var entry = ThrowHelper.Required(cache.RawReader.GetEntryRaw(key, token), "Missing physical entry.");
            rows.Add(new RangeInventoryTraceEntry(RangePartitioner.Hash(key.Key), key.Namespace, key.Key, entry.Value.Integer, entry.Version, entry.ExpiresUtc?.Ticks ?? 0));
        }
    }

    private static NodeCacheEntry<StoredValue> MakeEntry(RangeInventoryTraceEntry row) => new(
        StoredValue.FromInteger(row.Value),
        row.Version,
        row.Deadline == 0 ? null : new DateTime(row.Deadline, DateTimeKind.Utc));

    private static (ICacheOwner<StoredValue> Cache, NodeCache<SlotValue>.InventoryTraversal? Inventory) NewCache(TimeProvider clock, bool indexed, PayloadStore? payloads)
    {
        var node = new NodeCache<SlotValue>(clock, null, (payloads, indexed), expiry: DeadlineAuthority.CommittedRecords);
        return (new AcorinCacheAdapter<StoredValue>(node, clock, payloads), indexed ? node.Inventory : null);
    }

    private static GroupIdempotencyRecord Receipt(string operation, string key, ulong index, DateTime now) => new(
        "alpha",
        operation,
        new byte[] { 1 },
        ReplicaOutcomeCodec.Applied,
        GroupRecordKind.UserMutation,
        now,
        now,
        index,
        1)
    {
        RoutingKey = Encoding.UTF8.GetBytes(key),
    };

    private static ReplicaLogRecord Record(RangeInventoryTraceEntry row, ulong index, string kind) => new(
        index,
        1,
        index.ToString(CultureInfo.InvariantCulture),
        row.Namespace,
        new byte[] { 1 },
        "client",
        row.Namespace,
        Encoding.UTF8.GetBytes(row.Key),
        kind,
        default,
        ReplicaOutcomeCodec.NotApplied,
        row.Deadline,
        0,
        0);

    private static ValueTask RestoreAsync(ICacheOwner<StoredValue> cache, RangeInventoryTraceEntry row, CancellationToken token) =>
        cache.InsertRecoveryAsync(new CacheKey(row.Namespace, row.Key), MakeEntry(row), token);

    private static async Task VerifyImageAsync(
        ICacheOwner<StoredValue> cache,
        NodeCache<SlotValue>.InventoryTraversal? inventory,
        RangeInventoryTrace model,
        string checkpoint,
        CancellationToken token)
    {
        var actual = await CaptureAsync(cache, inventory, token);
        _ = await Assert.That(model.Accepts(FirstHash, End, actual)).IsTrue().Because(checkpoint);
    }

    private static void VerifyNegativeControls(RangeInventoryTrace model, RangeInventoryTraceEntry[] image)
    {
        if (image.Length != 3 || model.Accepts(FirstHash, End, [image[0], image[1]]) || model.Accepts(FirstHash, End, [image[0], image[1], image[2] with { Version = 199 }]) ||
            model.Accepts(FirstHash, End, [image[0], image[1], image[2] with { Hash = OtherHash }]) ||
            model.Accepts(FirstHash, End, [image[0], image[1], image[2] with { Value = 777 }]) ||
            model.Accepts(FirstHash, End, [image[0], image[1], image[2] with { Deadline = 799 }]))
            throw new InvalidOperationException("The model failed to reject a corrupted observation.");
    }

    private static async Task VerifyRangesAsync(
        NodeCache<SlotValue>.InventoryTraversal inventory,
        ICacheOwner<StoredValue> cache,
        RangeInventoryTraceEntry[] expected,
        CancellationToken token)
    {
        var physical = new HashSet<CacheKey>();
        await foreach (var key in cache.EnumerateLiveKeysAsync(token, true))
            _ = await Assert.That(physical.Add(key)).IsTrue();

        // Independent System.IO.Hashing vectors. Do not derive expected order or cuts from the server partitioner.
        const ulong abc = 0x78AF5F94892F3950UL;
        const ulong tagged = 0xA40F7D1E8B07CD66UL;
        const ulong literal = 0xE6C632B61E964E1FUL;
        var end = (UInt128)1 << 64;
        ulong[] cuts = [0, abc, abc + 1, tagged, literal];
        var observed = new List<SlotKey>();
        for (var i = 0; i < cuts.Length; i++)
        {
            var upper = i + 1 == cuts.Length ? end : cuts[i + 1];
            await foreach (var key in inventory.EnumerateRangeKeysAsync(cuts[i], upper, true, token))
            {
                var hash = key.Key switch { "abc" => abc, "{a}" => tagged, "a" => literal, _ => throw new InvalidOperationException() };
                _ = await Assert.That(hash >= cuts[i] && hash < upper).IsTrue();
                observed.Add(key);
            }
        }

        _ = await Assert.That(observed.Count).IsEqualTo(expected.Length);
        var index = 0;
        await foreach (var key in inventory.EnumerateRangeKeysAsync(0, end, true, token))
        {
            var row = expected[index];
            _ = await Assert.That(key).IsEqualTo(observed[index++]);
            _ = await Assert.That(key).IsEqualTo(new SlotKey(row.Namespace, row.Key));
            var lookup = new CacheKey(key.Namespace, key.Key);
            _ = await Assert.That(physical.Remove(lookup)).IsTrue();
            var entry = ThrowHelper.Required(cache.RawReader.GetEntryRaw(lookup, token), "Indexed key has no physical entry.");
            _ = await Assert.That((entry.Value.Integer, entry.Version, entry.ExpiresUtc?.Ticks ?? 0)).IsEqualTo((row.Value, row.Version, row.Deadline));
        }

        _ = await Assert.That(index).IsEqualTo(expected.Length);
        _ = await Assert.That(physical).IsEmpty();
    }
}
