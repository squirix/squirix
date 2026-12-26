using System;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.UnitTests;

/// <summary>Independent byte vectors for persisted and transported range boundaries.</summary>
[Immutable]
public sealed class RangeBoundaryCodecTests
{
    /// <summary>Checks unsigned byte order and the distinct terminal marker.</summary>
    [Test]
    public async Task CanonicalBytes()
    {
        await CheckAsync(0, false, "000000000000000000").ConfigureAwait(false);
        await CheckAsync(0x0123456789ABCDEFUL, false, "000123456789ABCDEF").ConfigureAwait(false);
        await CheckAsync(1UL << 63, false, "008000000000000000").ConfigureAwait(false);
        await CheckAsync(ulong.MaxValue, false, "00FFFFFFFFFFFFFFFF").ConfigureAwait(false);
        await CheckAsync((UInt128)ulong.MaxValue + 1, true, "01").ConfigureAwait(false);
    }

    /// <summary>Verifies rejection without partially writing a tag or truncating a value.</summary>
    [Test]
    public async Task RejectedWritesLeaveBufferUntouched()
    {
        var bytes = Convert.FromHexString("AAAAAAAAAAAAAAAAAA");
        var end = (UInt128)ulong.MaxValue + 1;
        (UInt128 Value, bool Final, int Length)[] invalid =
        [
            (end, true, 0), (end, false, 9), (end + 1, true, 9),
            (end + 1, false, 9), (1, true, 9), (1, false, 8),
        ];
        foreach (var (value, final, length) in invalid)
        {
            var accepted = RangeBoundaryCodec.TryWrite(bytes.AsSpan(0, length), value, final, out var written);
            _ = await Assert.That(accepted).IsFalse();
            _ = await Assert.That(written).IsEqualTo(0);
            _ = await Assert.That(Convert.ToHexString(bytes)).IsEqualTo("AAAAAAAAAAAAAAAAAA");
        }
    }

    /// <summary>Checks truncation, surplus payload, unknown tags and illegal end positions.</summary>
    [Test]
    public async Task RejectsMalformedFields()
    {
        string[] invalid =
        [
            string.Empty, "00", "0001020304050607", "00010203040506070809",
            "0100", "010000000000000000", "02", "FF0000000000000000",
        ];
        foreach (var hex in invalid)
        {
            var bytes = Convert.FromHexString(hex);
            _ = await Assert.That(RangeBoundaryCodec.TryRead(bytes, false, out _)).IsFalse();
            _ = await Assert.That(RangeBoundaryCodec.TryRead(bytes, true, out _)).IsFalse();
        }

        _ = await Assert.That(RangeBoundaryCodec.TryRead([1], false, out _)).IsFalse();
        _ = await Assert.That(RangeBoundaryCodec.TryRead(new byte[9], true, out _)).IsFalse();
    }

    private static async Task CheckAsync(UInt128 value, bool final, string hex)
    {
        var expected = Convert.FromHexString(hex);
        var bytes = new byte[expected.Length + 1];
        bytes[^1] = 0xAA;
        var accepted = RangeBoundaryCodec.TryWrite(bytes, value, final, out var written);
        _ = await Assert.That(accepted).IsTrue();
        _ = await Assert.That(written).IsEqualTo(expected.Length);
        _ = await Assert.That(Convert.ToHexString(bytes)).IsEqualTo(hex + "AA");
        var parsed = RangeBoundaryCodec.TryRead(expected, final, out var actual);
        _ = await Assert.That(parsed).IsTrue();
        _ = await Assert.That(actual).IsEqualTo(value);
    }
}
