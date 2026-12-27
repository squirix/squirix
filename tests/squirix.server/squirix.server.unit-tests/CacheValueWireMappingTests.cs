using System;
using System.Text;
using System.Text.Json;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests;

/// <summary>Maps stored cache values to their wire form.</summary>
[Immutable]
public sealed class CacheValueWireMappingTests : ServerUnitTestBase
{
    /// <summary>A borrowed slice is copied before storage so it can be reused by the producer.</summary>
    [Test]
    public async Task BorrowedBinaryMappingCopiesOnlyTheSlice()
    {
        byte[] input = [255, 1, 0, 2, 254];
        var wire = new CacheValue { BinaryValue = input.AsMemory(1, 3) };

        var stored = ServerWireMapping.MapCacheValue<StoredValue>(wire);
        input.AsSpan().Clear();

        _ = await Assert.That(stored.Memory.Span.SequenceEqual(new byte[] { 1, 0, 2 })).IsTrue();
    }

    /// <summary>A decimal keeps every digit on the wire.</summary>
    [Test]
    public async Task DecimalKeepsAllDigits()
    {
        var wire = ServerWireMapping.CacheValueToWire(12345678901234567.123456789m);

        _ = await Assert.That(wire.KindCase).IsEqualTo(CacheValue.KindOneofCase.JsonUtf8);
        _ = await Assert.That(Encoding.UTF8.GetString(wire.JsonUtf8.Span)).IsEqualTo("12345678901234567.123456789");
    }

    /// <summary>Default-valued value types are scalars, not null.</summary>
    [Test]
    public async Task DefaultedValueTypesAreNotNull()
    {
        _ = await Assert.That(new NodeCacheEntry<int> { Value = 0, Version = 1 }.MapToWire().Value!.KindCase).IsEqualTo(CacheValue.KindOneofCase.Int64Value);
        _ = await Assert.That(new NodeCacheEntry<bool> { Value = false, Version = 1 }.MapToWire().Value!.KindCase).IsEqualTo(CacheValue.KindOneofCase.BoolValue);
        _ = await Assert.That(new NodeCacheEntry<double> { Value = 0.0, Version = 1 }.MapToWire().Value!.KindCase).IsEqualTo(CacheValue.KindOneofCase.DoubleValue);
    }

    /// <summary>A scalar element maps to its native kind, and a number, an object or an array to its own text.</summary>
    /// <param name="text">The JSON text of the element.</param>
    /// <param name="kind">The expected wire kind.</param>
    [Test]
    [Arguments("\"s\"", "StringValue")]
    [Arguments("true", "BoolValue")]
    [Arguments("false", "BoolValue")]
    [Arguments("null", "NullValue")]
    [Arguments("12345678901234567890", "JsonUtf8")]
    [Arguments("1.25", "JsonUtf8")]
    [Arguments("[1,{\"k\":2},null]", "JsonUtf8")]
    [Arguments("{\"n\":1}", "JsonUtf8")]
    public async Task ElementsMapByKind(string text, string kind)
    {
        var wire = ServerWireMapping.CacheValueToWire(JsonElement.Parse(text));

        _ = await Assert.That(wire.KindCase).IsEqualTo(Enum.Parse<CacheValue.KindOneofCase>(kind));
        _ = await Assert.That(
            !string.Equals(kind, nameof(CacheValue.KindOneofCase.JsonUtf8), StringComparison.Ordinal) || string.Equals(
                Encoding.UTF8.GetString(wire.JsonUtf8.Span),
                text,
                StringComparison.Ordinal)).IsTrue();
    }

    /// <summary>An entry maps its value and both deadlines.</summary>
    [Test]
    public async Task EntryMapsValueAndDeadlines()
    {
        var source = new NodeCacheEntry<object?>
        {
            Value = "text",
            Version = 3,
            ExpiresUtc = new DateTime(2026, 8, 1, 12, 0, 0, DateTimeKind.Utc),
            Expiration = TimeSpan.FromMinutes(5),
        };

        var wire = source.MapToWire();

        _ = await Assert.That(wire.Value!.StringValue).IsEqualTo("text");
        _ = await Assert.That(wire.ExpiresUtc).IsEqualTo(source.ExpiresUtc.Value);
        _ = await Assert.That(wire.Expiration).IsEqualTo(TimeSpan.FromMinutes(5));
    }

    /// <summary>An entry without deadlines maps none.</summary>
    [Test]
    public async Task EntryWithoutDeadlinesMapsNone()
    {
        var wire = new NodeCacheEntry<object?> { Value = 1, Version = 1 }.MapToWire();

        _ = await Assert.That(wire.ExpiresUtc).IsNull();
        _ = await Assert.That(wire.Expiration).IsNull();
    }

    /// <summary>An incoming JSON value can share its full payload while borrowed ranges must be copied.</summary>
    [Test]
    public async Task IncomingJsonKeepsPayloadOwnership()
    {
        var owned = Encoding.UTF8.GetBytes("[42]");
        var frame = Encoding.UTF8.GetBytes("xx[42]yy");
        var direct = ServerWireMapping.MapCacheValue<StoredValue>(new CacheValue { JsonUtf8 = owned });
        var borrowed = ServerWireMapping.MapCacheValue<StoredValue>(new CacheValue { JsonUtf8 = frame.AsMemory(2, 4) });
        frame.AsSpan().Clear();

        _ = await Assert.That(direct.Memory.Span.Overlaps(owned, out var offset)).IsTrue();
        _ = await Assert.That(offset).IsEqualTo(0);
        _ = await Assert.That(borrowed.Memory.Span.SequenceEqual("[42]"u8)).IsTrue();
    }

    /// <summary>An element parsed with comments and trailing commas maps to its own raw text, which the server does not rewrite.</summary>
    [Test]
    public async Task LenientElementKeepsRawText()
    {
        var element = JsonElement.Parse("[1, /* note */ 2,]", new JsonDocumentOptions { CommentHandling = JsonCommentHandling.Skip, AllowTrailingCommas = true });

        var wire = ServerWireMapping.CacheValueToWire(element);

        _ = await Assert.That(wire.KindCase).IsEqualTo(CacheValue.KindOneofCase.JsonUtf8);
        _ = await Assert.That(Encoding.UTF8.GetString(wire.JsonUtf8.Span)).IsEqualTo(element.GetRawText());
    }

    /// <summary>An arbitrary object is serialized to JSON text.</summary>
    [Test]
    public async Task ObjectSerializesToJsonKind()
    {
        var wire = ServerWireMapping.CacheValueToWire(new SamplePayload { Id = 1, Name = "n" });

        _ = await Assert.That(wire.KindCase).IsEqualTo(CacheValue.KindOneofCase.JsonUtf8);
        using var document = JsonDocument.Parse(wire.JsonUtf8);
        _ = await Assert.That(document.RootElement.GetProperty("Id").GetInt32()).IsEqualTo(1);
    }

    /// <summary>Storage can share an owned payload without consuming the request value.</summary>
    [Test]
    public async Task OwnedBinaryMappingKeepsPayloadAvailable()
    {
        byte[] bytes = [1, 255, 2];
        var wire = CacheValue.FromOwnedBinary(bytes);

        var stored = ServerWireMapping.MapCacheValue<StoredValue>(wire);

        _ = await Assert.That(stored.Memory.Span.Overlaps(bytes, out var offset)).IsTrue();
        _ = await Assert.That(offset).IsEqualTo(0);
        _ = await Assert.That(wire.BinaryValue.Span.SequenceEqual(bytes)).IsTrue();
    }

    /// <summary>Every scalar maps to its own kind, and an integer of any width travels as an int64.</summary>
    [Test]
    public async Task ScalarsMapToNativeKinds()
    {
        _ = await Assert.That(ServerWireMapping.CacheValueToWire<string>(null).KindCase).IsEqualTo(CacheValue.KindOneofCase.NullValue);
        _ = await Assert.That(ServerWireMapping.CacheValueToWire("s").StringValue).IsEqualTo("s");
        _ = await Assert.That(ServerWireMapping.CacheValueToWire(true).BoolValue).IsTrue();
        _ = await Assert.That(ServerWireMapping.CacheValueToWire(1.25d).DoubleValue).IsEqualTo(1.25d);
        _ = await Assert.That(ServerWireMapping.CacheValueToWire(1.5f).DoubleValue).IsEqualTo(1.5d);
        _ = await Assert.That(ServerWireMapping.CacheValueToWire(42).Int64Value).IsEqualTo(42L);
        _ = await Assert.That(ServerWireMapping.CacheValueToWire(long.MaxValue).Int64Value).IsEqualTo(long.MaxValue);
        _ = await Assert.That(ServerWireMapping.CacheValueToWire<short>(-3).Int64Value).IsEqualTo(-3L);
        _ = await Assert.That(ServerWireMapping.CacheValueToWire(uint.MaxValue).Int64Value).IsEqualTo(uint.MaxValue);
        _ = await Assert.That(ServerWireMapping.CacheValueToWire<byte>(7).Int64Value).IsEqualTo(7L);
    }

    /// <summary>A stored JSON value goes to the wire as the very bytes it holds, not as a copy.</summary>
    [Test]
    public async Task StoredJsonBytesAreSharedWithTheWire()
    {
        var stored = JsonValueKit.Create("""{"id":1}""");

        var wire = ServerWireMapping.CacheValueToWire<object?>(stored);

        _ = await Assert.That(wire.KindCase).IsEqualTo(CacheValue.KindOneofCase.JsonUtf8);
        _ = await Assert.That(wire.JsonUtf8.Span.Overlaps(stored.Bytes.Span, out var offset)).IsTrue();
        _ = await Assert.That(offset).IsEqualTo(0);
        _ = await Assert.That(wire.JsonUtf8.Length).IsEqualTo(stored.Length);
    }

    /// <summary>An element that is the default value maps to null.</summary>
    [Test]
    public async Task UndefinedElementMapsToNull()
    {
        var wire = ServerWireMapping.CacheValueToWire(default(JsonElement));

        _ = await Assert.That(wire.KindCase).IsEqualTo(CacheValue.KindOneofCase.NullValue);
    }
}
