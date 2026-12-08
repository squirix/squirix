using System;
using System.Text.Json;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests;

/// <summary>Writes native scalar wire values as JSON text without intermediate buffers.</summary>
[Immutable]
public sealed class CacheValueScalarJsonTests : ServerUnitTestBase
{
    /// <summary>A double keeps its exact round-trip value.</summary>
    [Test]
    public async Task DoublesRoundTripAsJson()
    {
        var ordinary = Write(new CacheValue { DoubleValue = 1.5d });
        var largest = Write(new CacheValue { DoubleValue = double.MaxValue });
        var smallest = Write(new CacheValue { DoubleValue = double.Epsilon });

        _ = await Assert.That(ordinary.Written).IsEqualTo(ordinary.Expected);
        _ = await Assert.That(ordinary.Element.GetDouble()).IsEqualTo(1.5d);
        _ = await Assert.That(largest.Written).IsEqualTo(largest.Expected);
        _ = await Assert.That(largest.Element.GetDouble()).IsEqualTo(double.MaxValue);
        _ = await Assert.That(smallest.Written).IsEqualTo(smallest.Expected);
        _ = await Assert.That(smallest.Element.GetDouble()).IsEqualTo(double.Epsilon);
    }

    /// <summary>Every 64-bit integer keeps every digit, including values beyond the exact double range.</summary>
    [Test]
    public async Task IntegersRoundTripAsJson()
    {
        var minimum = Write(new CacheValue { Int64Value = long.MinValue });
        var precise = Write(new CacheValue { Int64Value = 9_007_199_254_740_993L });

        _ = await Assert.That(minimum.Written).IsEqualTo(minimum.Expected);
        _ = await Assert.That(minimum.Element.GetInt64()).IsEqualTo(long.MinValue);
        _ = await Assert.That(precise.Written).IsEqualTo(precise.Expected);
        _ = await Assert.That(precise.Element.GetInt64()).IsEqualTo(9_007_199_254_740_993L);
    }

    /// <summary>Booleans and null use their JSON literals.</summary>
    [Test]
    public async Task LiteralsRoundTripAsJson()
    {
        var yes = Write(new CacheValue { BoolValue = true });
        var no = Write(new CacheValue { BoolValue = false });
        var none = Write(new CacheValue { NullValue = NullValue.NullValue });

        _ = await Assert.That(yes.Written).IsEqualTo(yes.Expected);
        _ = await Assert.That(yes.Element.GetBoolean()).IsTrue();
        _ = await Assert.That(no.Written).IsEqualTo(no.Expected);
        _ = await Assert.That(no.Element.GetBoolean()).IsFalse();
        _ = await Assert.That(none.Written).IsEqualTo(none.Expected);
        _ = await Assert.That(none.Element.ValueKind).IsEqualTo(JsonValueKind.Null);
    }

    /// <summary>A string longer than the stack threshold keeps every character.</summary>
    [Test]
    public async Task LongStringRoundTripsAsJson()
    {
        var text = new string('x', 300) + "\"é";
        var (expected, written, element) = Write(new CacheValue { StringValue = text });

        _ = await Assert.That(written).IsEqualTo(expected);
        _ = await Assert.That(element.GetString()).IsEqualTo(text);
    }

    /// <summary>NaN and infinities are not JSON numbers and are refused by both the measurer and the writer.</summary>
    [Test]
    public void NonFiniteDoublesAreRejected()
    {
        foreach (var value in new[] { double.NaN, double.PositiveInfinity, double.NegativeInfinity })
        {
            var wire = new CacheValue { DoubleValue = value };
            _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(wire, static candidate => _ = CacheValueWire.GetScalarJsonLength(candidate));
            _ = NodeExceptionAssert.For<ArgumentOutOfRangeException>().Throws(
                wire,
                static candidate =>
                {
                    Span<byte> buffer = stackalloc byte[32];
                    _ = CacheValueWire.WriteScalarJson(candidate, buffer);
                });
        }
    }

    /// <summary>A string keeps quotes, escapes, control characters and non-ASCII text through JSON text.</summary>
    /// <param name="text">The scalar text.</param>
    [Test]
    [Arguments("plain")]
    [Arguments("a\"b\\c\n\t\r\f\b")]
    [Arguments("café 😀")]
    [Arguments("\u0001\u001f")]
    public async Task StringRoundTripsAsJson(string text)
    {
        var (expected, written, element) = Write(new CacheValue { StringValue = text });

        _ = await Assert.That(written).IsEqualTo(expected);
        _ = await Assert.That(element.GetString()).IsEqualTo(text);
    }

    private static Scalar Write(CacheValue wire)
    {
        var length = CacheValueWire.GetScalarJsonLength(wire);
        var buffer = length <= CacheValueWire.StackScalarJsonBytes ? stackalloc byte[CacheValueWire.StackScalarJsonBytes] : new byte[length];
        var written = CacheValueWire.WriteScalarJson(wire, buffer);
        return new Scalar(length, written, JsonElement.Parse(buffer[..written]));
    }

    private readonly record struct Scalar(int Expected, int Written, JsonElement Element);
}
