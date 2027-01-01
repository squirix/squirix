using System;
using System.IO;

namespace Squirix.Networking.Scurry;

internal readonly struct WireBodyParser<T>
{
    private readonly WireDecoder<T> _decode;

    internal WireBodyParser(WireDecoder<T> decode)
    {
        _decode = decode;
    }

    /// <summary>Decodes a message that borrows byte fields from the caller's frame.</summary>
    /// <param name="frame">Memory kept alive and unchanged throughout consumption of this message.</param>
    /// <returns>The decoded message.</returns>
    /// <param name="names">Optional per-connection cache name reuse.</param>
    internal T ParseBorrowed(ReadOnlyMemory<byte> frame, WireNameCache? names = null)
    {
        var reader = new WireReader(frame.Span, frame, names);
        return Decode(ref reader);
    }

    internal T ParseFrom(ReadOnlySpan<byte> bytes, WireNameCache? names = null)
    {
        var reader = new WireReader(bytes, names: names);
        return Decode(ref reader);
    }

    internal T ParseFrom(byte[] buffer, int offset, int length) => ParseFrom(buffer.AsSpan(offset, length));

    private T Decode(ref WireReader reader)
    {
        // In both single-key requests the first non-namespace text field is the key.
        reader.ReuseKey = typeof(T) == typeof(GetValueAsyncRequest) || typeof(T) == typeof(SetEntryAsyncRequest);
        var result = _decode(ref reader);
        return reader.Remaining == 0 ? result : throw new InvalidDataException("Unexpected trailing bytes in a wire message.");
    }
}
