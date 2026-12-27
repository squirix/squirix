using System;
using System.Buffers;

namespace Squirix.Server.Storage;

/// <summary>Keeps oversized journal and snapshot buffers out of the shared power-of-two buckets.</summary>
internal static class PayloadBuffer
{
    private const int LargestPooledBytes = 32 * 1024 * 1024;

    internal static bool IsPooled(int length) => length <= LargestPooledBytes;

    internal static void Release(byte[] buffer)
    {
        if (IsPooled(buffer.Length))
            ArrayPool<byte>.Shared.ReturnCleared(buffer);
    }

    internal static byte[] Rent(int length) => IsPooled(length) ? ArrayPool<byte>.Shared.Rent(length) : GC.AllocateUninitializedArray<byte>(length);
}
