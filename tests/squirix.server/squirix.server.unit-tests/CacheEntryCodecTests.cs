using System;
using System.Buffers.Binary;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Storage.Codecs;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests;

/// <summary>Unit tests for <see cref="CacheEntryCodec" />.</summary>
[Immutable]
public sealed class CacheEntryCodecTests : ServerUnitTestBase
{
    /// <summary>Length computation matches the documented golden size for a minimal integer entry.</summary>
    [Test]
    public async Task ComputeEncodedLengthMatchesGolden()
    {
        var entry = new NodeCacheEntry<object?>(42, 4);

        // Expires flag (1) + expiration flag (1) + version (8) + empty tags (2) + int64 value (1 + 8).
        _ = await Assert.That(CacheEntryCodec.ComputeEncodedLength(entry)).IsEqualTo(21);
    }

    /// <summary>ComputeEncodedLength rejects tag dictionaries exceeding ushort.MaxValue entries.</summary>
    [Test]
    public void EncodedLengthRejectsExcessiveTagCount()
    {
        var tags = EntryTagsKit.CreateCount(65_536);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(new NodeCacheEntry<object?>(null, tags: tags), static value => CacheEntryCodec.ComputeEncodedLength(value));
    }

    /// <summary>Expiry skips allocation only after the replica headers and the complete payload have been validated.</summary>
    [Test]
    public async Task ExpiredReplicaStillValidatesBothOrigins()
    {
        var first = new ReplicaEntryOrigin(Guid.NewGuid(), 17);
        var second = new ReplicaEntryOrigin(Guid.NewGuid(), 28);
        var original = new NodeCacheEntry<string>("value", 4, DateTime.UnixEpoch).WithReplicaOrigin(in first);
        var moved = original.MoveToReplica(in second);
        var encoded = new byte[CacheEntryCodec.ComputeEncodedLength(moved)];
        CacheEntryCodec.Write(moved, encoded);
        _ = await Assert.That(CacheEntryCodec.IsWellFormed(encoded)).IsTrue();
        _ = await Assert.That(CacheEntryCodec.TryRead<string>(encoded, out var expired, out var length, DateTime.UnixEpoch)).IsTrue();
        _ = await Assert.That(expired).IsNull();
        _ = await Assert.That(length).IsEqualTo(encoded.Length);

        // Flags, absolute deadline, relative expiry flag and version precede two (group, index) pairs.
        const int start = 1 + 8 + 1 + 8;
        foreach (var offset in new[] { start, start + 24 })
        {
            byte[] malformed = [.. encoded];
            malformed.AsSpan(offset, 16).Clear();
            _ = await Assert.That(CacheEntryCodec.IsWellFormed(malformed)).IsFalse();
            _ = await Assert.That(CacheEntryCodec.TryRead<string>(malformed, out _, out var read, DateTime.UnixEpoch)).IsFalse();
            _ = await Assert.That(read).IsEqualTo(0);
        }

        byte[] missingOrigin = [.. encoded];
        missingOrigin[0] &= 0xfd;
        _ = await Assert.That(CacheEntryCodec.IsWellFormed(missingOrigin)).IsFalse();
        _ = await Assert.That(CacheEntryCodec.TryRead<string>(missingOrigin, out _, out _, DateTime.UnixEpoch)).IsFalse();
    }

    /// <summary>Checks tag and version preservation through migration, a physical read and durable encoding.</summary>
    /// <param name="tagged">Whether to preserve a tag as well as the logical version.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task MovedEntryPreservesVersion(bool tagged)
    {
        var first = new ReplicaEntryOrigin(Guid.NewGuid(), 17);
        var second = new ReplicaEntryOrigin(Guid.NewGuid(), 28);
        var third = new ReplicaEntryOrigin(Guid.NewGuid(), 39);
        var tags = tagged ? new Dictionary<string, string>(StringComparer.Ordinal) { ["tenant"] = "north" }.ToFrozenDictionary(StringComparer.Ordinal) : null;
        var original = new NodeCacheEntry<string>("value", 4, DateTime.UnixEpoch, tags: tags).WithReplicaOrigin(in first);
        var moved = original.MoveToReplica(in second).MoveToReplica(in third);
        var read = new CacheEntryRead<string>(moved.Value, moved.Version, moved.ExpiresUtc, moved.Tags)
        {
            ReplicaOrigin = AcorinConversions.ToEntryOrigin(moved.ReplicaOrigin),
            InheritedVersion = AcorinConversions.ToEntryInherited(moved.InheritedVersion),
        }.ToCoreEntry();
        var encoded = new byte[CacheEntryCodec.ComputeEncodedLength(read)];
        CacheEntryCodec.Write(read, encoded);
        _ = await Assert.That(CacheEntryCodec.TryRead<string>(encoded, out var restored, out var consumed)).IsTrue();
        _ = await Assert.That(consumed).IsEqualTo(encoded.Length);
        _ = await Assert.That(restored!.ReplicaOrigin).IsEqualTo(third);
        _ = await Assert.That(restored.CurrentVersion).IsEqualTo(first);
        _ = await Assert.That(restored.Version).IsEqualTo(4L);
        _ = await Assert.That(restored.ExpiresUtc).IsEqualTo(DateTime.UnixEpoch);
        _ = await Assert.That(restored.Tags?["tenant"]).IsEqualTo(tagged ? "north" : null);
        _ = await Assert.That(original.ReplicaOrigin).IsEqualTo(first);
        _ = await Assert.That(original.InheritedVersion).IsNull();
    }

    /// <summary>A plain JSON entry must overwrite a reused buffer exactly like the full header encoder.</summary>
    [Test]
    public async Task PlainJsonMatchesFullHeader()
    {
        const long version = 0x0102030405060708;
        byte[] json = [.. "{\"value\":42}"u8];
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromJson(json), version);
        var size = CacheEntryCodec.ComputeEncodedLength(null, null, null, CacheEntryCodec.ComputeValueLength(entry.Value));
        _ = await Assert.That(CacheEntryCodec.ComputeEncodedLength(entry)).IsEqualTo(size);
        var expected = new byte[size];
        var offset = CacheEntryCodec.WriteHeader(null, null, version, null, expected);
        _ = await Assert.That(offset + CacheEntryCodec.WriteValue(entry.Value, expected.AsSpan(offset))).IsEqualTo(size);
        var actual = new byte[size + 1];
        actual.AsSpan().Fill(0xff);
        _ = await Assert.That(CacheEntryCodec.WriteMeasured(entry, actual)).IsEqualTo(size);
        _ = await Assert.That(actual.AsSpan(0, size).SequenceEqual(expected)).IsTrue();
        _ = await Assert.That(actual[size]).IsEqualTo(byte.MaxValue);
    }

    /// <summary>Numeric coercions used by typed journal reads succeed.</summary>
    [Test]
    public async Task ReadCoercesNumericValues()
    {
        _ = await Assert.That(CacheEntryCodec.TryRead<int>(JournalEntryPayloadKit.EncodePut(42L), out var asInt, out _)).IsTrue();
        _ = await Assert.That(asInt!.Value).IsEqualTo(42);

        _ = await Assert.That(CacheEntryCodec.TryRead<long>(JournalEntryPayloadKit.EncodePut(99L), out var asLong, out _)).IsTrue();
        _ = await Assert.That(asLong!.Value).IsEqualTo(99L);

        _ = await Assert.That(CacheEntryCodec.TryRead<float>(JournalEntryPayloadKit.EncodePut(1.5d), out var asFloat, out _)).IsTrue();
        _ = await Assert.That(asFloat!.Value).IsEqualTo(1.5f);

        _ = await Assert.That(CacheEntryCodec.TryRead<double>(JournalEntryPayloadKit.EncodePut(2.5d), out var asDouble, out _)).IsTrue();
        _ = await Assert.That(asDouble!.Value).IsEqualTo(2.5d);

        _ = await Assert.That(CacheEntryCodec.TryRead<int>(JournalEntryPayloadKit.EncodePut("nope"), out _, out _)).IsFalse();
        _ = await Assert.That(CacheEntryCodec.TryRead<string>(JournalEntryPayloadKit.EncodePut(null), out var asNull, out _)).IsTrue();
        _ = await Assert.That(asNull!.Value).IsNull();
    }

    /// <summary>Read decodes the golden wire bytes into the minimal integer entry.</summary>
    [Test]
    public async Task ReadReadsGoldenWireBytes()
    {
        byte[] golden =
        [
            0x00, 0x00,
            0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
            0x04, 0x2A, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];

        _ = await Assert.That(CacheEntryCodec.TryRead<object?>(golden, out var entry, out var bytesRead)).IsTrue();
        _ = await Assert.That(bytesRead).IsEqualTo(21);
        _ = await Assert.That(entry!.Value).IsEqualTo(42L);
        _ = await Assert.That(entry.Version).IsEqualTo(4);
        _ = await Assert.That(entry.ExpiresUtc).IsNull();
        _ = await Assert.That(entry.Expiration).IsNull();
    }

    /// <summary>Only the UTC tick flag is accepted for absolute deadlines.</summary>
    [Test]
    public async Task DeadlineUnitsAreExplicit()
    {
        var entry = new NodeCacheEntry<object?>(42L, 1, new DateTime(1, DateTimeKind.Utc));
        var encoded = new byte[CacheEntryCodec.ComputeEncodedLength(entry)];
        CacheEntryCodec.Write(entry, encoded);
        _ = await Assert.That(encoded[0]).IsEqualTo(byte.CreateChecked(8));
        _ = await Assert.That(BinaryPrimitives.ReadInt64LittleEndian(encoded.AsSpan(1))).IsEqualTo(1L);
        _ = await Assert.That(CacheEntryCodec.TryRead<object?>(encoded, out var current, out _)).IsTrue();
        _ = await Assert.That(current!.ExpiresUtc).IsEqualTo(entry.ExpiresUtc);

        encoded[0] = 1;
        _ = await Assert.That(CacheEntryCodec.TryRead<object?>(encoded, out _, out _)).IsFalse();
        encoded[0] = 9;
        _ = await Assert.That(CacheEntryCodec.TryRead<object?>(encoded, out _, out _)).IsFalse();
    }

    /// <summary>An absolute expiry no DateTimeOffset holds makes TryRead return false rather than throw.</summary>
    [Test]
    public async Task ReadRejectsExpiresOutOfRange()
    {
        var entry = new NodeCacheEntry<object?>(42L, 1, new DateTime(2026, 7, 1, 12, 0, 0, DateTimeKind.Utc));
        var encoded = new byte[CacheEntryCodec.ComputeEncodedLength(entry)];
        CacheEntryCodec.Write(entry, encoded);

        // The expires flag opens the envelope and the UTC ticks follow it.
        BinaryPrimitives.WriteInt64LittleEndian(encoded.AsSpan(1), long.MaxValue);
        _ = await Assert.That(CacheEntryCodec.TryRead<object?>(encoded, out _, out _)).IsFalse();
    }

    /// <summary>TryRead fails on truncated envelopes.</summary>
    [Test]
    public async Task ReadReturnsFalseForTruncatedEnvelope()
    {
        _ = await Assert.That(CacheEntryCodec.TryRead<object?>([], out _, out var bytesRead)).IsFalse();
        _ = await Assert.That(bytesRead).IsEqualTo(0);

        // No expiration, version 1, and the maximum tag count without any tag fields.
        byte[] truncatedTags = [0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0xFF, 0xFF];
        _ = await Assert.That(CacheEntryCodec.TryRead<object?>(truncatedTags, out _, out bytesRead)).IsFalse();
        _ = await Assert.That(bytesRead).IsEqualTo(0);
    }

    /// <summary>Decimal and byte[] values round-trip through the codec.</summary>
    [Test]
    public async Task RoundTripsDecimalAndByteArrayValues()
    {
        await RoundTripValueAsync(12.5m);
        byte[] payload = [9, 8, 7];
        await RoundTripValueAsync(payload);
    }

    /// <summary>Metadata and tags round-trip through the codec.</summary>
    [Test]
    public async Task RoundTripsMetadataAndTags()
    {
        var entry = new NodeCacheEntry<object?>("payload", 3, new DateTime(2026, 6, 1, 12, 0, 0, DateTimeKind.Utc), TimeSpan.FromMinutes(5), EntryTagsKit.RegionWest);
        var length = CacheEntryCodec.ComputeEncodedLength(entry);
        var capture = new DecodedCapture();
        BufferKit.WithBuffer(
            length,
            (entry, capture),
            static (ctx, buffer) =>
            {
                CacheEntryCodec.Write(ctx.entry, buffer);
                ctx.capture.ReadOk = CacheEntryCodec.TryRead<object?>(buffer, out var roundTrip, out _);
                ctx.capture.Entry = roundTrip;
            });

        _ = await Assert.That(capture.ReadOk).IsTrue();
        var decodedEntry = await Assert.That(capture.Entry).IsNotNull();
        _ = await Assert.That(decodedEntry.Value).IsEqualTo(entry.Value);
        _ = await Assert.That(decodedEntry.ExpiresUtc).IsEqualTo(entry.ExpiresUtc);
        _ = await Assert.That(decodedEntry.Expiration).IsEqualTo(entry.Expiration);
        _ = await Assert.That(decodedEntry.Version).IsEqualTo(entry.Version);
        _ = await Assert.That(decodedEntry.Tags?["region"]).IsEqualTo("west");
    }

    /// <summary>Primitive values round-trip through the codec.</summary>
    /// <param name="value">Value under test.</param>
    [Test]
    [Arguments(null)]
    [Arguments(true)]
    [Arguments(false)]
    [Arguments("hello")]
    [Arguments(42)]
    [Arguments(42L)]
    [Arguments(3.14d)]
    public async Task RoundTripsPrimitiveValues(object? value)
    {
        var entry = new NodeCacheEntry<object?> { Value = value, Version = 7 };
        var length = CacheEntryCodec.ComputeEncodedLength(entry);
        var bytes = BufferKit.ToOwnedBytes(length, entry, static (state, buffer) => CacheEntryCodec.Write(state, buffer));

        _ = await Assert.That(CacheEntryCodec.TryRead<object?>(bytes, out var roundTrip, out var bytesRead)).IsTrue();
        _ = await Assert.That(bytesRead).IsEqualTo(bytes.Length);
        _ = await Assert.That(ValueEquals(value, roundTrip!.Value)).IsTrue();
        _ = await Assert.That(roundTrip.Version).IsEqualTo(7);
    }

    /// <summary>Write emits the documented golden wire bytes for a minimal integer entry.</summary>
    [Test]
    public async Task WriteMatchesGoldenWireBytes()
    {
        var entry = new NodeCacheEntry<object?>(42, 4);
        var actual = WriteEntry(entry);

        // No-expiry flag, no-expiration flag, version 4, zero tags,
        // Int64 value-kind tag (4) with 42 little-endian.
        byte[] golden =
        [
            0x00, 0x00,
            0x04, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00, 0x00,
            0x04, 0x2A, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
        ];
        await SequenceAssert.EqualAsync(golden, actual);
        return;

        static byte[] WriteEntry(NodeCacheEntry<object?> value)
        {
            var length = CacheEntryCodec.ComputeEncodedLength(value);
            Span<byte> encoded = stackalloc byte[length];
            CacheEntryCodec.Write(value, encoded);
            var copy = new byte[length];
            encoded.CopyTo(copy);
            return copy;
        }
    }

    /// <summary>Write rejects destinations that are too small for the encoded entry.</summary>
    [Test]
    public void WriteThrowsWhenDestinationIsTooSmall()
    {
        var entry = new NodeCacheEntry<object?> { Value = "abc", Version = 1 };
        var length = CacheEntryCodec.ComputeEncodedLength(entry);
        _ = NodeExceptionAssert.For<ArgumentException>().Throws(
            entry,
            length - 1,
            static (e, tooSmall) =>
            {
                Span<byte> destination = stackalloc byte[tooSmall];
                CacheEntryCodec.Write(e, destination);
            });
    }

    private static async Task RoundTripValueAsync(object? value)
    {
        var entry = new NodeCacheEntry<object?> { Value = value, Version = 4 };
        var length = CacheEntryCodec.ComputeEncodedLength(entry);
        var capture = new DecodedCapture();
        BufferKit.WithBuffer(
            length,
            (entry, capture),
            static (ctx, buffer) =>
            {
                CacheEntryCodec.Write(ctx.entry, buffer);
                ctx.capture.ReadOk = CacheEntryCodec.TryRead<object?>(buffer, out var roundTrip, out _);
                ctx.capture.Entry = roundTrip;
            });

        _ = await Assert.That(capture.ReadOk).IsTrue();
        var decodedValue = capture.Entry!.Value;
        if (value is byte[] expectedBytes)
        {
            var decodedBytes = (await Assert.That(decodedValue).IsTypeOf<byte[]>())!;
            await SequenceAssert.EqualAsync(expectedBytes, decodedBytes);
        }
        else
        {
            _ = await Assert.That(decodedValue).IsEqualTo(value);
        }
    }

    private static bool ValueEquals(object? expected, object? actual) => expected switch
    {
        int i when actual is long l => i == l,
        int i when actual is int j => i == j,
        long l when actual is long r => l == r,
        double d when actual is double r => Math.Abs(d - r) < 0.0001,
        _ => Equals(expected, actual),
    };

    private sealed class DecodedCapture
    {
        internal NodeCacheEntry<object?>? Entry { get; set; }

        internal bool ReadOk { get; set; }
    }
}
