using System;
using System.Runtime.CompilerServices;
using System.Runtime.InteropServices;
using System.Runtime.Intrinsics;
using System.Runtime.Intrinsics.X86;

namespace Squirix.Server.LocalCache.Acorin;

internal static class CachedBlockCopy
{
    internal static void Write(ReadOnlySpan<byte> source, Span<byte> destination)
    {
        if (!Sse2.IsSupported || source.Length < 4096 || source.Overlaps(destination))
        {
            source.CopyTo(destination);
            return;
        }

        if (destination.Length < source.Length)
            throw new ArgumentException("Destination is shorter than the source.", nameof(destination));
        ref var src = ref MemoryMarshal.GetReference(source);
        ref var dst = ref MemoryMarshal.GetReference(destination);
        var i = 0;
        for (; i <= source.Length - 64; i += 64)
        {
            CopyVector(ref src, ref dst, i);
            CopyVector(ref src, ref dst, i + 16);
            CopyVector(ref src, ref dst, i + 32);
            CopyVector(ref src, ref dst, i + 48);
        }

        source[i..].CopyTo(destination[i..]);
    }

    [MethodImpl(MethodImplOptions.AggressiveInlining)]
    private static void CopyVector(ref byte source, ref byte destination, int offset)
    {
        var vectorOffset = nuint.CreateTruncating(offset);
        Vector128.LoadUnsafe(ref source, vectorOffset).StoreUnsafe(ref destination, vectorOffset);
    }
}
