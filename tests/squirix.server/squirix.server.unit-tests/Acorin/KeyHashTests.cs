using System;
using System.Buffers.Binary;
using System.Security.Cryptography;
using System.Threading.Tasks;
using Squirix.Server.Acorin.Primitives;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Exceptions;

namespace Squirix.Server.UnitTests.Acorin;

/// <summary>Checks persisted key hashes against independent reference implementations.</summary>
public sealed class KeyHashTests
{
    private static ReadOnlySpan<long> Seeds => [0, 317, -7];

    /// <summary>Verifies signed seeds, unaligned keys and every length through four KiB.</summary>
    /// <param name="gxHash">Whether to select GxHash; otherwise selects XXH3.</param>
    /// <param name="expected">The SHA-256 digest of the reference hash outputs.</param>
    /// <exception cref="SkipTestException">GxHash needs hardware AES instructions.</exception>
    [Test]
    [Arguments(true, "98ED3CF66A534CF4AC68BEFBF5777806FAEEF1283FEB26B204BA879390E092AB")]
    [Arguments(false, "71BAA1E10845679B6CD239425C1EF101437EAA4C9CD7BE0FD97F6C23BDBF1CAA")]
    public async Task KeyHashesMatchReferenceCorpus(bool gxHash, string expected)
    {
        if (gxHash && !GxHash.IsAccelerated)
            throw new SkipTestException("Hardware AES is required for GxHash.");
        _ = await Assert.That(ComputeCorpusDigest(gxHash)).IsEqualTo(expected);
    }

    private static string ComputeCorpusDigest(bool gxHash)
    {
        using var digest = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        var buffer = new byte[4099];
        for (var i = 0; i < buffer.Length; i++)
            buffer[i] = byte.CreateTruncating((i * 37) + (i / 11));

        Span<byte> output = stackalloc byte[sizeof(ulong)];
        foreach (var seed in Seeds)
            for (var length = 0; length <= 4096; length++)
            {
                var key = buffer.AsSpan(3, length);
                var hash = gxHash ? GxHash.Compute(key, seed) : XxHash3.Compute(key, ulong.CreateTruncating(seed));
                BinaryPrimitives.WriteUInt64LittleEndian(output, hash);
                digest.AppendData(output);
            }

        return Convert.ToHexString(digest.GetHashAndReset());
    }
}
