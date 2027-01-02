using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Disk;
using Squirix.Server.Acorin.Index;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Logging;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks version ownership of large Acorin reads across publication and replacement.</summary>
public sealed class RecentPayloadTests
{
    /// <summary>A response retains its original bytes across a same-size replacement or key reuse.</summary>
    /// <param name="remove">Delete and reinsert the key before completing the first response.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ResponseDuringReplacement(bool remove, CancellationToken token)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var cache = new NodeCache<SlotValue>(TimeProvider.System, null, payloads: storage);
        var key = SlotKey.Default("large");
        var first = LargeSuffix(17);
        await cache.InsertRecoveryAsync(key, new SlotEntry<SlotValue>(first, 1), token);
        using var resume = new ManualResetEventSlim();
        var started = new TaskCompletionSource<ReadOnlyMemory<byte>>(TaskCreationOptions.RunContinuationsAsynchronously);
        await using var reader = ThreadRace.Start(
            (cache, key, started, resume, token),
            static s =>
            {
                var response = s.cache.GetEntry(s.key, s.token)!;
                var bytes = response.Value.Memory;
                var split = bytes.Length / 2;
                if (response.Version != 1 || bytes.Span[..split].IndexOfAnyExcept(byte.CreateChecked(17)) >= 0)
                    throw new InvalidDataException("Unexpected first response prefix.");
                s.started.SetResult(bytes);
                s.resume.Wait(s.token);
                if (bytes.Span[split..].IndexOfAnyExcept(byte.CreateChecked(17)) >= 0)
                    throw new InvalidDataException("A replacement changed the response suffix.");
            },
            static s => s.resume.Set(),
            token);
        _ = await Task.WhenAny(started.Task, reader.Completion).WaitAsync(token);
        if (reader.Completion.IsCompleted)
            await reader.Completion;

        _ = await Assert.That((await started.Task).Equals(first.Memory)).IsTrue();
        if (remove)
        {
            _ = cache.Remove(key, token);
            _ = await Assert.That(cache.GetEntry(key, token)).IsNull();
        }

        var second = LargeSuffix(91);
        cache.Set(key, new SlotEntry<SlotValue>(second, 2), token);
        var current = cache.GetEntry(key, token)!;
        _ = await Assert.That(current.Version).IsEqualTo(2L);
        _ = await Assert.That(current.Value.Memory.Equals(second.Memory)).IsTrue();
        _ = await Assert.That(current.Value.Memory.Span.IndexOfAnyExcept(byte.CreateChecked(91))).IsEqualTo(-1);
        resume.Set();
        await reader.Completion;
    }

    /// <summary>A header staged by a writer cannot be combined with the previous slot revision.</summary>
    [Test]
    public async Task UnpublishedLargeValue()
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var slots = new SlotDirectory<SlotValue>();
        using var index = new KeyedSlotIndex<SlotValue>(storage, slots, new Lock(), TimeProvider.System);
        var key = SlotKey.Default("staged");
        var lookup = new CacheLookupKey(key.Namespace, key.Key);
        var metadata = new CacheEntryRead<SlotValue>(default, 1, null, null);
        var node = slots.Add(key, key.GetHashCode(), in metadata, null, null, out _);
        var original = index.PrepareValue(in node, key, SlotValue.FromInteger(42), false, out var retired, default);
        node.WriteValue(key, original);
        index.CompleteWrite(in node, key, original, retired);
        var replacement = LargeSuffix(23);
        var pending = index.PrepareValue(in node, key, replacement, false, out retired, default);
        var during = index.Read(in lookup, out _, out _);
        node.WriteValue(key, pending);
        index.CompleteWrite(in node, key, pending, retired);
        var after = index.Read(in lookup, out var read, out _);
        _ = await Assert.That(during).IsEqualTo(CacheReadOutcome.Unsure);
        _ = await Assert.That(after).IsEqualTo(CacheReadOutcome.Present);
        _ = await Assert.That(read.Value.Memory.Equals(replacement.Memory)).IsTrue();
    }

    /// <summary>A cold read shares its owned bytes through compaction but cannot bypass expiry.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ColdReadAcrossCompaction(CancellationToken token)
    {
        using var storage = PayloadStore.Create(new DiagnosticSinkAdapter(NullLogger<PayloadStore>.Instance));
        var clock = new FakeTimeProvider();
        var cache = new NodeCache<SlotValue>(clock, null, payloads: storage);
        var key = SlotKey.Default("compact");
        var original = LargeSuffix(17);
        cache.Set(key, new SlotEntry<SlotValue>(original, 1), token);
        var bytes = new byte[original.Memory.Length];
        bytes.AsSpan().Fill(33);
        var expiry = clock.GetUtcNow().UtcDateTime.AddMinutes(1);
        cache.Set(key, new SlotEntry<SlotValue>(SlotValue.FromBinary(bytes), 2, expiry), token);
        var cold = cache.GetEntry(key, token)!;
        _ = await Assert.That(cold.Value.Memory.Span.SequenceEqual(bytes)).IsTrue();
        _ = await Assert.That(cold.Value.Memory.Equals(bytes.AsMemory())).IsFalse();
        var backing = storage.BackingStore!;
        backing.Flush();
        var result = backing.Compact(0);
        _ = await Assert.That(result.Published).IsTrue();
        var after = cache.GetEntry(key, token)!;
        _ = await Assert.That(after.Value.Memory.Equals(cold.Value.Memory)).IsTrue();
        _ = await Assert.That(after.Version).IsEqualTo(2L);
        _ = await Assert.That(after.ExpiresUtc).IsEqualTo(expiry);
        clock.Advance(TimeSpan.FromMinutes(1));
        _ = await Assert.That(cache.GetEntry(key, token)).IsNull();
        _ = await Assert.That(original.Memory.Span.IndexOfAnyExcept(byte.CreateChecked(17))).IsEqualTo(-1);
    }

    private static SlotValue LargeSuffix(byte fill)
    {
        var bytes = new byte[ExtentLog.ExtentBytes + 2];
        bytes.AsSpan(1).Fill(fill);
        return SlotValue.FromPayloadSuffix(SlotValueKind.Binary, bytes, 1);
    }
}
