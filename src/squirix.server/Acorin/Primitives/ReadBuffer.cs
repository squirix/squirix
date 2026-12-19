using System;

namespace Squirix.Server.Acorin.Primitives;

/// <summary>Single-consumer scratch space. Returned bytes remain valid until the next read into this buffer.</summary>
internal sealed class ReadBuffer
{
    internal const int Limit = 64 * 1024;
    private byte[] _bytes = [];

    internal ArraySegment<byte> Copy(ReadOnlySpan<byte> record)
    {
        if (_bytes.Length < record.Length)
            _bytes = GC.AllocateUninitializedArray<byte>(record.Length);

        // Slot values address variable-length payloads by their offset from the end.
        var offset = _bytes.Length - record.Length;
        record.CopyTo(_bytes.AsSpan(offset));
        return new ArraySegment<byte>(_bytes, offset, record.Length);
    }
}
