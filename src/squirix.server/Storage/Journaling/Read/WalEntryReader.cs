using System;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Read;

/// <summary>Single-use WAL entry valid only while staging a snapshot scratch run.</summary>
internal sealed class WalEntryReader
{
    private readonly WalInput _input;
    private ReadOnlyMemory<byte> _first;
    private int _remaining;

    internal WalEntryReader(WalInput input, ReadOnlyMemory<byte> first, int remaining, uint crc)
    {
        _input = input;
        _first = first;
        _remaining = remaining;
        Length = first.Length + remaining;
        Crc = crc;
    }

    internal int Length { get; }

    private uint Crc { get; set; }

    internal uint Finish()
    {
        // Covered records and self-evictions still require full validation.
        _first = default;
        while (_remaining > 0)
            _ = Read();

        return Crc32C.Finalize(Crc);
    }

    internal ReadOnlySpan<byte> Read()
    {
        // The WAL checksum already covers the bytes read with the record prefix.
        if (!_first.IsEmpty)
        {
            var bytes = _first.Span;
            _first = default;
            return bytes;
        }

        if (_remaining == 0)
            return default;

        var chunk = _input.ReadWindow(_remaining);
        Crc = Crc32C.Append(Crc, chunk);
        _remaining -= chunk.Length;
        return chunk;
    }
}
