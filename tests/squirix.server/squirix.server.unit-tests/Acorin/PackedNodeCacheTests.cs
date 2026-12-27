using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Cache;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Exercises the server store across sealing, slot reuse and relocation with outstanding readers.</summary>
public sealed class PackedNodeCacheTests
{
    /// <summary>Compares the entire packed key when a supplementary character crosses the decoding boundary.</summary>
    [Test]
    public async Task ComparesWholePackedUnicodeKey()
    {
        var prefix = new string('a', 255);
        var suffix = new string('ж', 300);
        var key = SlotKey.Default($"{prefix}🦊{suffix}");
        var incoming = new SlotPayload<SlotValue>(key, SlotValue.FromInteger(42));
        var slot = PackedSlotPage<SlotValue>.Seal(new SlotPayload<SlotValue>[1], 0, incoming).Read(0);

        _ = await Assert.That(slot.Matches(key)).IsTrue();
        _ = await Assert.That(slot.Matches(SlotKey.Default($"{prefix}🦊{suffix}z"))).IsFalse();
        _ = await Assert.That(slot.Matches(SlotKey.Default($"{prefix}🦊{suffix[..^1]}"))).IsFalse();
        _ = await Assert.That(slot.Matches(SlotKey.Default($"{prefix}🦉{suffix}"))).IsFalse();
        _ = await Assert.That(slot.Matches(SlotKey.Default($"{prefix}🦊{suffix[..^1]}Ж"))).IsFalse();
    }

    /// <summary>Returned binary values remain usable across later writes, reclamation and reinsertion.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublishedSlicesSurviveReclamation(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<SlotValue>(TimeProvider.System, new EntrySizeEstimator<SlotValue>());
        var deadline = DateTime.MaxValue;
        var key = new SlotKey("scope", "ключ-🦊");
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromBinary([4, 7, 9]), 12, deadline), cancellationToken);
        for (var i = 0; i < 320; i++)
            cache.Set(SlotKey.Default(i.ToString(CultureInfo.InvariantCulture)), new SlotEntry<SlotValue>(SlotValue.FromInteger(i)), cancellationToken);

        var held = cache.GetEntry(key, cancellationToken)!;
        _ = await Assert.That(held.Value.IsSlice).IsTrue();
        _ = await Assert.That(held.ExpiresUtc).IsEqualTo(deadline);
        _ = await Assert.That(held.Version).IsEqualTo(12L);
        _ = await Assert.That(cache.GetValue(SlotKey.Default(key.Key), cancellationToken).Found).IsFalse();
        for (var i = 0; i < 320; i++)
            _ = cache.Remove(SlotKey.Default(i.ToString(CultureInfo.InvariantCulture)), cancellationToken);

        var large = new byte[20_000];
        large[^1] = 89;
        _ = await Assert.That(cache.Update(key, SlotValue.FromBinary(large), cancellationToken)).IsTrue();
        var largeRead = cache.GetValue(key, cancellationToken).Value;
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromText("replacement"), 13), cancellationToken);
        _ = await Assert.That(cache.Remove(key, cancellationToken)).IsTrue();
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromBoolean(true)), cancellationToken);
        _ = await Assert.That(held.Value.Memory.Span.SequenceEqual(new byte[] { 4, 7, 9 })).IsTrue();
        _ = await Assert.That(largeRead.Memory.Span[^1]).IsEqualTo(large[^1]);
        _ = await Assert.That(cache.GetValue(key, cancellationToken).Value.Boolean).IsTrue();
    }

    /// <summary>Same-length rewrites preserve every previously returned slice, including after switching from fixed to variable record lengths.</summary>
    /// <param name="mixed">Whether the page contains variable length records and a fallback value.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RewritesPreserveSealedPageSlices(bool mixed, CancellationToken cancellationToken)
    {
        const int count = 272;
        var cache = new NodeCache<SlotValue>(TimeProvider.System, new EntrySizeEstimator<SlotValue>());
        var keys = new SlotKey[count];
        var originals = new SlotValue[count];
        var saved = new SlotValue[count];
        for (var i = 0; i < count; i++)
        {
            keys[i] = SlotKey.Default(i.ToString("X4", CultureInfo.InvariantCulture));
            var size = mixed ? 1 + (i % 7) : 4;
            var bytes = new byte[mixed && i == 32 ? 20_000 : size];
            Array.Fill(bytes, byte.CreateTruncating(i));
            originals[i] = SlotValue.FromBinary(bytes);
            cache.Set(keys[i], new SlotEntry<SlotValue>(originals[i]), cancellationToken);
        }

        for (var i = 0; i < count; i++)
            saved[i] = cache.GetValue(keys[i], cancellationToken).Value;

        _ = await Assert.That(saved[0].IsSlice).IsTrue();
        _ = await Assert.That(saved[16].IsSlice).IsTrue();

        for (var i = count - 1; i >= 0; i--)
        {
            var bytes = new byte[originals[i].Memory.Length];
            Array.Fill(bytes, byte.CreateTruncating(i + 1));
            _ = await Assert.That(cache.Update(keys[i], SlotValue.FromBinary(bytes), cancellationToken)).IsTrue();
        }

        // Force a change of representation after the rewrites and recheck all other values.
        cache.Set(keys[0], new SlotEntry<SlotValue>(SlotValue.FromText("different length")), cancellationToken);
        for (var i = 0; i < count; i++)
        {
            _ = await Assert.That(saved[i].Memory.Span.SequenceEqual(originals[i].Memory.Span)).IsTrue();
            if (i == 0)
                continue;
            var current = cache.GetValue(keys[i], cancellationToken).Value;
            _ = await Assert.That(current.Memory.Length).IsEqualTo(originals[i].Memory.Length);
            _ = await Assert.That(current.Memory.Span.ContainsAnyExcept(byte.CreateTruncating(i + 1))).IsFalse();
        }

        _ = await Assert.That(cache.GetValue(keys[0], cancellationToken).Value.Memory.Span.SequenceEqual("different length"u8)).IsTrue();
    }

    /// <summary>Two namespaces may share a key on the same page through fallback writes, relocation and slot reuse.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SharedKeyKeepsItsNamespaceWhenSlotsMove(CancellationToken cancellationToken)
    {
        var cache = new NodeCache<SlotValue>(TimeProvider.System, new EntrySizeEstimator<SlotValue>());
        const byte first = 1;
        const byte second = 2;
        const byte marker = 11;
        var a = new SlotKey("alpha", "same");
        var b = new SlotKey("beta", "same");
        cache.Set(a, new SlotEntry<SlotValue>(SlotValue.FromBinary([first])), cancellationToken);
        cache.Set(b, new SlotEntry<SlotValue>(SlotValue.FromBinary([second])), cancellationToken);
        for (var i = 0; i < 32; i++)
            cache.Set(SlotKey.Default(i.ToString(CultureInfo.InvariantCulture)), new SlotEntry<SlotValue>(default), cancellationToken);

        var held = cache.GetValue(b, cancellationToken).Value;
        _ = await Assert.That(held.IsSlice).IsTrue();
        var large = new byte[32_768];
        large[0] = marker;
        cache.Set(b, new SlotEntry<SlotValue>(SlotValue.FromBinary(large)), cancellationToken);
        var fallback = cache.GetValue(b, cancellationToken).Value;
        _ = await Assert.That(fallback.Memory.Length).IsEqualTo(large.Length);
        _ = await Assert.That(cache.GetValue(a, cancellationToken).Value.Memory.Span[0]).IsEqualTo(first);
        for (var i = 0; i < 128; i++)
            cache.Set(b, new SlotEntry<SlotValue>(SlotValue.FromInteger(i)), cancellationToken);

        _ = await Assert.That(cache.Remove(b, cancellationToken)).IsTrue();
        var c = new SlotKey("gamma", "same");
        cache.Set(c, new SlotEntry<SlotValue>(SlotValue.FromText("last")), cancellationToken);
        _ = await Assert.That(cache.GetValue(b, cancellationToken).Found).IsFalse();
        _ = await Assert.That(cache.GetValue(c, cancellationToken).Value.Memory.Span.SequenceEqual("last"u8)).IsTrue();
        _ = await Assert.That(cache.GetValue(a, cancellationToken).Value.Memory.Span[0]).IsEqualTo(first);
        _ = await Assert.That(held.Memory.Span[0]).IsEqualTo(second);
        _ = await Assert.That(fallback.Memory.Span[0]).IsEqualTo(marker);
    }
}
