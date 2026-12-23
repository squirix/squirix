using System;
using System.Text;
using System.Threading.Tasks;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Tests;

/// <summary>Independent System.IO.Hashing XXH3 vectors compiled against both endpoint assemblies.</summary>
public sealed class RangePartitionerTests
{
    /// <summary>Checks full keys, literal braces, Unicode and storage encoding.</summary>
    [Test]
    public async Task FullKeysMatchWireAndStorage()
    {
        (string Key, ulong Expected)[] vectors =
        [
            ("a", 0xE6C632B61E964E1FUL),
            ("abc", 0x78AF5F94892F3950UL),
            ("{a}", 0xA40F7D1E8B07CD66UL),
            ("x{a}", 0x2D88A268C172E7DBUL),
            ("y{a}", 0xA6014D9CF4CBAE91UL),
            ("é", 0xF7940A006CF10CB3UL),
            ("e\u0301", 0xDC0BA6F9447885A8UL),
            ("🍒", 0x95BA0995BB81CC48UL),
            (" Русский ", 0x020810BB5CE2AC37UL),
            (new string('界', 1024), 0xD19F2EB657149EB2UL),
        ];
        var field = GC.AllocateUninitializedArray<byte>(RangeBoundaryCodec.FiniteSize);
        foreach (var (key, expected) in vectors)
        {
            _ = await Assert.That(RangePartitioner.Hash(key)).IsEqualTo(expected);
            _ = await Assert.That(RangePartitioner.HashUtf8(Encoding.UTF8.GetBytes(key))).IsEqualTo(expected);
            _ = await Assert.That(RangeBoundaryCodec.TryWrite(field, expected, false, out var size)).IsTrue();
            _ = await Assert.That(size).IsEqualTo(9);
            _ = await Assert.That(RangeBoundaryCodec.TryRead(field, false, out UInt128 stored)).IsTrue();
            _ = await Assert.That(stored).IsEqualTo((UInt128)expected);
        }
    }

    /// <summary>Rejects malformed sequences before routing.</summary>
    [Test]
    public async Task MalformedKeysAreRejected()
    {
        foreach (var key in new[] { string.Empty, " \u2002", "x\0", "\u0080x", new string('a', 1025) })
        {
            _ = await Assert.That(RejectsText(key)).IsTrue();
            _ = await Assert.That(RejectsBytes(Encoding.UTF8.GetBytes(key))).IsTrue();
        }

        _ = await Assert.That(RejectsText("\uD800")).IsTrue();
        _ = await Assert.That(RejectsText("a\uDC00")).IsTrue();
        foreach (var invalid in new byte[][] { [0xC0, 0x80], [0xED, 0xA0, 0x80], [0xF0, 0x90], [0xFF] })
            _ = await Assert.That(RejectsBytes(invalid)).IsTrue();
    }

    private static bool RejectsText(string key)
    {
        try
        {
            _ = RangePartitioner.Hash(key);
            return false;
        }
        catch (ArgumentException)
        {
            return true;
        }
    }

    private static bool RejectsBytes(byte[] bytes)
    {
        try
        {
            _ = RangePartitioner.HashUtf8(bytes);
            return false;
        }
        catch (ArgumentException)
        {
            return true;
        }
    }
}
