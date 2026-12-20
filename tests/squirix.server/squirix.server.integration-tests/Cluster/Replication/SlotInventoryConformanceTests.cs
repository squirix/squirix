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
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Logging;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Compares real handoff inventory with an independent model of applied records.</summary>
public sealed class SlotInventoryConformanceTests
{
    private const int MovedSlot = 12_739;
    private const int OtherSlot = 12_182;
    private const string FirstKey = "{123456789}ж";
    private const string SecondKey = "{123456789}字";
    private const string OtherKey = "{foo}other";
    private static readonly HandoffInterval Interval = new(MovedSlot, new Guid(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), new Guid(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), 1, 2, 3, null, null);

    /// <summary>Indexed traversal and fallback agree with the model through apply and cold restoration.</summary>
    /// <param name="indexed">Whether the resident slot index is active.</param>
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
        ICacheOwner<StoredValue> cache = NewCache(clock, indexed, payloads);
        var applied = new RequestCacheAdapter<StoredValue>(cache);
        var model = new SlotInventoryTrace();
        var deadline = clock.GetUtcNow().AddSeconds(2).UtcDateTime.Ticks;
        var a = new SlotInventoryTraceEntry(MovedSlot, "alpha", FirstKey, 10, 1, deadline);
        var b = new SlotInventoryTraceEntry(MovedSlot, "beta", FirstKey, 20, 1, 0);
        var c = new SlotInventoryTraceEntry(MovedSlot, "alpha", SecondKey, 30, 1, 0);
        var outside = new SlotInventoryTraceEntry(OtherSlot, "alpha", OtherKey, 90, 1, 0);
        await ApplyAndVerifyAsync((cache, applied, model), a, 1, "first write", token);
        await ApplyAndVerifyAsync((cache, applied, model), b, 2, "same key in another namespace", token);
        await ApplyAndVerifyAsync((cache, applied, model), c, 3, "second key in the selected slot", token);
        await ApplyWriteAsync(applied, outside, 4, token);
        model.Apply(outside);
        await VerifyImageAsync(cache, model, "initial", token);

        var newer = c with { Value = 31, Version = 2 };
        await ApplyWriteAsync(applied, newer, 5, token);
        model.Apply(newer);
        var checkpoint = await CaptureAsync(cache, token);
        _ = await Assert.That(model.Accepts(MovedSlot, checkpoint)).IsTrue().Because("overwrite before recovery");
        VerifyNegativeControls(model, checkpoint);

        clock.Advance(TimeSpan.FromSeconds(3));
        await VerifyImageAsync(cache, model, "elapsed deadline before committed expiry", token);
        await ApplyDeleteAsync(applied, b, 6, token);
        model.Remove(b.Slot, b.Namespace, b.Key);
        await VerifyImageAsync(cache, model, "delete in one namespace", token);
        await ApplyDeleteAsync(applied, a, 7, token);
        model.Remove(a.Slot, a.Namespace, a.Key);
        await VerifyImageAsync(cache, model, "remove and committed expiry", token);

        using var restartedPayloads = keyed ? PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance)) : null;
        ICacheOwner<StoredValue> restarted = NewCache(clock, indexed, restartedPayloads);
        foreach (var row in checkpoint)
            await RestoreAsync(restarted, row, token);

        var replay = new RequestCacheAdapter<StoredValue>(restarted);
        await ApplyDeleteAsync(replay, b, 6, token);
        await ApplyDeleteAsync(replay, a, 7, token);
        await VerifyImageAsync(restarted, model, "restored image and committed suffix", token);
    }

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
        var first = new SlotInventoryTraceEntry(0, "alpha", "abc", 10, 1, deadline);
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
        SlotInventoryTraceEntry[] checkpoint = [first, sibling, tagged, literal];
        await VerifyRangesAsync(node.Inventory, cache, checkpoint, token);
        var image = new List<SlotInventoryTraceEntry>();
        await foreach (var (key, entry) in cache.EnumerateLiveAsync(token))
            image.Add(new SlotInventoryTraceEntry(0, key.Namespace, key.Key, entry.Value.Integer, entry.Version, entry.ExpiresUtc?.Ticks ?? 0));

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

    private static async Task VerifyRangesAsync(
        NodeCache<SlotValue>.InventoryTraversal inventory, ICacheOwner<StoredValue> cache, SlotInventoryTraceEntry[] expected, CancellationToken token)
    {
        var physical = new HashSet<CacheKey>();
        await foreach (var key in cache.EnumerateLiveKeysAsync(token, includeExpired: true))
            _ = await Assert.That(physical.Add(key)).IsTrue();

        // Independent System.IO.Hashing vectors. Do not derive expected order or cuts from the server partitioner.
        const ulong Abc = 0x78AF5F94892F3950UL;
        const ulong Tagged = 0xA40F7D1E8B07CD66UL;
        const ulong Literal = 0xE6C632B61E964E1FUL;
        UInt128 end = (UInt128)1 << 64;
        ulong[] cuts = [0, Abc, Abc + 1, Tagged, Literal];
        var observed = new List<SlotKey>();
        for (int i = 0; i < cuts.Length; i++)
        {
            UInt128 upper = i + 1 == cuts.Length ? end : cuts[i + 1];
            await foreach (var key in inventory.EnumerateRangeKeysAsync(cuts[i], upper, true, token))
            {
                ulong hash = key.Key switch { "abc" => Abc, "{a}" => Tagged, "a" => Literal, _ => throw new InvalidOperationException() };
                _ = await Assert.That(hash >= cuts[i] && hash < upper).IsTrue();
                observed.Add(key);
            }
        }

        _ = await Assert.That(observed.Count).IsEqualTo(expected.Length);
        int index = 0;
        await foreach (var key in inventory.EnumerateRangeKeysAsync(0, end, true, token))
        {
            var row = expected[index];
            _ = await Assert.That(key).IsEqualTo(observed[index++]);
            _ = await Assert.That(key).IsEqualTo(new SlotKey(row.Namespace, row.Key));
            var lookup = new CacheKey(key.Namespace, key.Key);
            _ = await Assert.That(physical.Remove(lookup)).IsTrue();
            var entry = cache.RawReader.GetEntryRaw(lookup, token) ?? throw new InvalidOperationException("Indexed key has no physical entry.");
            _ = await Assert.That((entry.Value.Integer, entry.Version, entry.ExpiresUtc?.Ticks ?? 0)).IsEqualTo((row.Value, row.Version, row.Deadline));
        }

        _ = await Assert.That(index).IsEqualTo(expected.Length);
        _ = await Assert.That(physical).IsEmpty();
    }

    /// <summary>Outcomes remain enumerable by slot and durable boundary after snapshot replacement.</summary>
    [Test]
    public async Task SlotTraceKeepsReceiptsForAbsentKeys()
    {
        var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
        var now = clock.GetUtcNow().UtcDateTime;
        var state = new GroupIdempotencyState(16, TimeSpan.MaxValue, clock);
        var same = Receipt("retained-remove", FirstKey, 2, now);
        var later = Receipt("later", SecondKey, 5, now);
        var outside = Receipt("outside", OtherKey, 3, now);
        state.RestoreFromSnapshot([same, later, outside], now, []);
        var actual = state.ExportResolved(out _, 3, MovedSlot);
        _ = await Assert.That(actual.Count).IsEqualTo(1);
        _ = await Assert.That((actual[0].OperationId, actual[0].LogIndex)).IsEqualTo(("retained-remove", 2UL));
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(actual[0].OutcomePayload)).IsTrue();

        var returned = Receipt("replacement", SecondKey, 6, now);
        state.RestoreFromSnapshot([returned, outside], now, []);
        var rebuilt = state.ExportResolved(out _, 6, MovedSlot);
        _ = await Assert.That(rebuilt.Count).IsEqualTo(1);
        _ = await Assert.That(rebuilt[0].OperationId).IsEqualTo("replacement");
        _ = await Assert.That(state.ExportResolved(out _, 6, OtherSlot)[0].OperationId).IsEqualTo("outside");
    }

    private static AcorinCacheAdapter<StoredValue> NewCache(TimeProvider clock, bool indexed, PayloadStore? payloads) =>
        new(new NodeCache<SlotValue>(clock, null, (payloads, indexed), expiry: DeadlineAuthority.CommittedRecords), clock, payloads);

    private static async Task VerifyImageAsync(
        ICacheOwner<StoredValue> cache, SlotInventoryTrace model, string checkpoint, CancellationToken token)
    {
        var actual = await CaptureAsync(cache, token);
        _ = await Assert.That(model.Accepts(MovedSlot, actual)).IsTrue().Because(checkpoint);
    }

    private static async Task<SlotInventoryTraceEntry[]> CaptureAsync(ICacheOwner<StoredValue> cache, CancellationToken token)
    {
        var rows = new List<SlotInventoryTraceEntry>();
        await foreach (var image in ReplicaSourceImageCopy.EnumerateImageEntriesAsync(cache, Interval, token))
        {
            if (!JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(image.Payload.Span, image.ExpiresUtcTicks, out var entry, out _) || entry == null)
                throw new InvalidOperationException("The server emitted a malformed handoff image entry.");

            rows.Add(new SlotInventoryTraceEntry(
                MovedSlot,
                image.CacheName,
                Encoding.UTF8.GetString(image.Key.Span),
                entry.Value.Integer,
                entry.Version,
                entry.ExpiresUtc?.Ticks ?? 0));
        }

        return [.. rows];
    }

    private static void VerifyNegativeControls(SlotInventoryTrace model, SlotInventoryTraceEntry[] image)
    {
        if (image.Length != 3 || model.Accepts(MovedSlot, [image[0], image[1]]) ||
            model.Accepts(MovedSlot, [image[0], image[1], image[2] with { Version = 199 }]) ||
            model.Accepts(MovedSlot, [image[0], image[1], image[2] with { Slot = OtherSlot }]) ||
            model.Accepts(MovedSlot, [image[0], image[1], image[2] with { Value = 777 }]) ||
            model.Accepts(MovedSlot, [image[0], image[1], image[2] with { Deadline = 799 }]))
            throw new InvalidOperationException("The model failed to reject a corrupted observation.");
    }

    private static async Task ApplyAndVerifyAsync(
        (ICacheOwner<StoredValue> Physical, IRequestCache<StoredValue> Client, SlotInventoryTrace Model) context,
        SlotInventoryTraceEntry row,
        ulong index,
        string checkpoint,
        CancellationToken token)
    {
        await ApplyWriteAsync(context.Client, row, index, token);
        context.Model.Apply(row);
        await VerifyImageAsync(context.Physical, context.Model, checkpoint, token);
    }

    private static Task ApplyWriteAsync(IRequestCache<StoredValue> cache, SlotInventoryTraceEntry row, ulong index, CancellationToken token)
    {
        var entry = MakeEntry(row);
        var request = Record(row, index, ReplicaMutationKinds.Set) with
        {
            MutationPayload = ReplicaCacheApplier.EncodeEntry(entry),
            OutcomePayload = ReplicaOutcomeCodec.Applied,
        };
        return ReplicaCacheApplier.ApplyAsync(cache, in request, token);
    }

    private static Task ApplyDeleteAsync(IRequestCache<StoredValue> cache, SlotInventoryTraceEntry row, ulong index, CancellationToken token)
    {
        var request = Record(row, index, row.Deadline != 0 ? ReplicaMutationKinds.Expire : ReplicaMutationKinds.Remove);
        return ReplicaCacheApplier.ApplyAsync(cache, in request, token);
    }

    private static ReplicaLogRecord Record(SlotInventoryTraceEntry row, ulong index, string kind) => new(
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

    private static ValueTask RestoreAsync(ICacheOwner<StoredValue> cache, SlotInventoryTraceEntry row, CancellationToken token) =>
        cache.InsertRecoveryAsync(new CacheKey(row.Namespace, row.Key), MakeEntry(row), token);

    private static NodeCacheEntry<StoredValue> MakeEntry(SlotInventoryTraceEntry row) =>
        new(StoredValue.FromInteger(row.Value), row.Version, row.Deadline == 0 ? null : new DateTime(row.Deadline, DateTimeKind.Utc));

    private static GroupIdempotencyRecord Receipt(string operation, string key, ulong index, DateTime now) =>
        new("alpha", operation, new byte[] { 1 }, ReplicaOutcomeCodec.Applied, GroupRecordKind.UserMutation, now, now, index, 1)
        {
            RoutingKey = Encoding.UTF8.GetBytes(key),
        };
}
