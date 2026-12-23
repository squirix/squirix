using System;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.Acorin.Primitives;

internal static class KeyHasher
{
    private const long GxHashId = 2;
    private const long XxHash3Id = 1;

    internal static long AlgorithmId => GxHash.IsAccelerated ? GxHashId : XxHash3Id;

    internal static ulong Compute(ReadOnlySpan<byte> key, long seed) => GxHash.IsAccelerated ? GxHash.Compute(key, seed) : XxHash3.Compute(key, ulong.CreateTruncating(seed));

    internal static int Reduce(ulong hash, int count) =>
        int.CreateTruncating((ulong.CreateTruncating(uint.CreateTruncating(hash)) * uint.CreateTruncating(count)) >> 32);
}
