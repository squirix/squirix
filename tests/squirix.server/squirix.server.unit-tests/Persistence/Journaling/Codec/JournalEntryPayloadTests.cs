using System;
using System.Text.Json;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Codec;

/// <summary>Unit tests for <see cref="JournalEntryPayload" />.</summary>
[Immutable]
public sealed class JournalEntryPayloadTests : ServerUnitTestBase
{
    /// <summary>Only a detached array containing the exact suffix can back the recovered value.</summary>
    /// <exception cref="InvalidOperationException">A valid journal entry failed to decode.</exception>
    [Test]
    public async Task DetachedFrameRetainsOnlyExactSuffix()
    {
        foreach (var value in new[] { StoredValue.FromBinary([1, 2, 3]), StoredValue.FromOwnedJson([0xFF, 0x7B]), StoredValue.FromText("é") })
        {
            var bytes = JournalEntryPayloadKit.Encode(new NodeCacheEntry<StoredValue>(value, 9));
            byte[] frame = [7, .. bytes];
            byte[] padded = [.. frame, 0];
            byte[] other = [.. frame];
            var decoded = DecodeValue(frame, frame);
            _ = await Assert.That(ReferenceEquals(decoded.RawBits().Payload, frame)).IsTrue();
            _ = await Assert.That(decoded.Kind).IsEqualTo(value.Kind);
            _ = await Assert.That(decoded.Memory.Span.SequenceEqual(value.Memory.Span)).IsTrue();
            _ = await Assert.That(DecodeValue(frame, other).IsSlice).IsFalse();
            _ = await Assert.That(DecodeValue(padded, padded).IsSlice).IsFalse();
            _ = await Assert.That(DecodeValue(frame, null).IsSlice).IsFalse();
        }

        return;

        static StoredValue DecodeValue(byte[] frame, byte[]? owner)
        {
            return JournalEntryPayload.TryDecode<StoredValue>(frame.AsSpan(1), out var entry, out _, owner) && entry != null
                ? entry.Value
                : throw new InvalidOperationException("Failed to decode a valid journal entry.");
        }
    }

    /// <summary>Opaque JSON bytes that are not valid JSON survive the journal round trip byte for byte.</summary>
    [Test]
    public async Task InvalidJsonPayloadRoundTripsOpaquely()
    {
        byte[] json = [0xFF, 0x7B, 0x22, 0x61, 0x22];
        var entry = new NodeCacheEntry<object?>(JsonUtf8Value.FromCopy(json), 9);
        var prepared = JournalEntryPayload.PrepareEncode(entry);
        var buffer = JournalEntryPayloadKit.EncodePrepared(prepared);

        _ = await Assert.That(JournalEntryPayload.TryDecode<object?>(buffer, out var roundTrip, out _)).IsTrue();

        var value = (await Assert.That(roundTrip!.Value).IsTypeOf<JsonUtf8Value>())!;
        _ = await Assert.That(value.Bytes.Span.SequenceEqual(json)).IsTrue();
    }

    /// <summary>
    /// Derived properties on a base/interface-declared entry survive the journal encode/decode round-trip
    /// because <see cref="NodeCacheEntry{T}.Normalize" /> serializes the runtime type.
    /// </summary>
    [Test]
    public async Task ObjectEntryKeepsDerivedRuntimeType()
    {
        var entry = new NodeCacheEntry<IValueContract>(new DerivedValue { DerivedField = "journal-survives" });
        var prepared = JournalEntryPayload.PrepareEncode(entry);
        var buffer = JournalEntryPayloadKit.EncodePrepared(prepared);
        _ = await Assert.That(JournalEntryPayload.TryDecode<object?>(buffer, out var roundTrip, out _)).IsTrue();
        var decodedEntry = await Assert.That(roundTrip).IsNotNull();
        var json = (await Assert.That(decodedEntry.Value).IsTypeOf<JsonUtf8Value>())!;
        using var document = JsonDocument.Parse(json.Bytes);
        var element = document.RootElement;
        _ = await Assert.That(element.TryGetProperty("DerivedField", out var field) || element.TryGetProperty("derivedField", out field)).IsTrue();
        _ = await Assert.That(field.GetString()).IsEqualTo("journal-survives");
    }

    /// <summary>Disposing the same prepared value lease multiple times returns the rented buffer to the pool only once.</summary>
    [Test]
    public async Task PooledPayloadDisposeIsIdempotent()
    {
        var prepared = JournalEntryPayload.PrepareEncode(new NodeCacheEntry<string> { Value = "lease", Version = 1 });
        using var lease = JournalEntryPayload.PrepareValue("lease");
        var payload = JournalEntryPayloadKit.EncodePrepared(PreparedJournalEntryBase.WithValue(new NodeCacheEntry<string>("lease", 1), lease));

        // Golden lengths: flags (2) + version (8) + empty tags (2) + string value (1 + 4 + 5).
        _ = await Assert.That(prepared.EncodedLength).IsEqualTo(22);
        _ = await Assert.That(payload.Length).IsEqualTo(22);
        lease.Dispose();
        lease.Dispose();
        lease.Dispose();
    }

    /// <summary>Put payload round-trip entry metadata through the binary cache-entry codec.</summary>
    [Test]
    public async Task PutPayloadRoundTripsMetadata()
    {
        var entry = new NodeCacheEntry<string>("segmented-value", 1_234_567_890_123L, new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc), tags: EntryTagsKit.RegionWest);
        var prepared = JournalEntryPayload.PrepareEncode(entry);

        // Golden length: expiry (1 + 8) + no-expiration flag (1) + version (8) +
        // one tag (2 + 2 + 6 + 2 + 4) + string value (1 + 4 + 15).
        _ = await Assert.That(prepared.EncodedLength).IsEqualTo(54);
        var buffer = JournalEntryPayloadKit.EncodePrepared(prepared);
        _ = await Assert.That(JournalEntryPayload.TryDecode<string>(buffer, out var roundTrip, out _)).IsTrue();
        var decodedEntry = await Assert.That(roundTrip).IsNotNull();
        _ = await Assert.That(decodedEntry.Value).IsEqualTo(entry.Value);
        _ = await Assert.That(decodedEntry.Version).IsEqualTo(entry.Version);
        _ = await Assert.That(decodedEntry.ExpiresUtc).IsEqualTo(entry.ExpiresUtc);
        _ = await Assert.That(decodedEntry.Tags?["region"]).IsEqualTo("west");
    }

    /// <summary>Put payloads round-trip through the binary cache-entry codec.</summary>
    [Test]
    public async Task PutPayloadRoundTripsStringValue()
    {
        var entry = new NodeCacheEntry<string> { Value = "journal-value", Version = 4 };
        var prepared = JournalEntryPayload.PrepareEncode(entry);

        // Golden length: flags (2) + version (8) + empty tags (2) + string value (1 + 4 + 13).
        _ = await Assert.That(prepared.EncodedLength).IsEqualTo(30);
        var buffer = JournalEntryPayloadKit.EncodePrepared(prepared);
        _ = await Assert.That(JournalEntryPayload.TryDecode<string>(buffer, out var roundTrip, out _)).IsTrue();
        var decodedEntry = await Assert.That(roundTrip).IsNotNull();
        _ = await Assert.That(decodedEntry.Value).IsEqualTo("journal-value");
        _ = await Assert.That(decodedEntry.Version).IsEqualTo(4);
    }
}
