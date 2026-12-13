using System;
using System.Runtime.Intrinsics.X86;

namespace Squirix.Server.LocalCache.Acorin;

internal static class CacheBypassCopy
{
    internal static unsafe void Write(ReadOnlySpan<byte> source, Span<byte> destination, bool expiring)
    {
        if (!Sse2.IsSupported || source.Length < 4096 || source.Overlaps(destination))
        {
            source.CopyTo(destination);
            return;
        }

        if (destination.Length < source.Length)
            throw new ArgumentException("Destination is shorter than the source.", nameof(destination));
        fixed (byte* dst = destination)
        fixed (byte* src = source)
        {
            if (expiring && source.Length == 65536 && ((dst - src) & 4095) < 64)
            {
                CachedBlockCopy.Write(source, destination);
                return;
            }

            var head = int.CreateTruncating((64 - (new nint(dst) & 63)) & 63);
            source[..head].CopyTo(destination);
            var i = head;
            for (; i <= source.Length - 128; i += 128)
            {
                var block0 = Sse2.LoadVector128(src + i + 0);
                var block1 = Sse2.LoadVector128(src + i + 16);
                var block2 = Sse2.LoadVector128(src + i + 32);
                var block3 = Sse2.LoadVector128(src + i + 48);
                var block4 = Sse2.LoadVector128(src + i + 64);
                var block5 = Sse2.LoadVector128(src + i + 80);
                var block6 = Sse2.LoadVector128(src + i + 96);
                var block7 = Sse2.LoadVector128(src + i + 112);
                Sse2.StoreAlignedNonTemporal(dst + i + 0, block0);
                Sse2.StoreAlignedNonTemporal(dst + i + 16, block1);
                Sse2.StoreAlignedNonTemporal(dst + i + 32, block2);
                Sse2.StoreAlignedNonTemporal(dst + i + 48, block3);
                Sse2.StoreAlignedNonTemporal(dst + i + 64, block4);
                Sse2.StoreAlignedNonTemporal(dst + i + 80, block5);
                Sse2.StoreAlignedNonTemporal(dst + i + 96, block6);
                Sse2.StoreAlignedNonTemporal(dst + i + 112, block7);
            }

            for (; i <= source.Length - 64; i += 64)
            {
                Sse2.StoreAlignedNonTemporal(dst + i, Sse2.LoadVector128(src + i));
                Sse2.StoreAlignedNonTemporal(dst + i + 16, Sse2.LoadVector128(src + i + 16));
                Sse2.StoreAlignedNonTemporal(dst + i + 32, Sse2.LoadVector128(src + i + 32));
                Sse2.StoreAlignedNonTemporal(dst + i + 48, Sse2.LoadVector128(src + i + 48));
            }

            source[i..].CopyTo(destination[i..]);
            Sse.StoreFence();
        }
    }
}
