using System;
using System.Buffers;
using System.IO;

namespace Squirix.Server.Node.Hosting;

/// <summary>Stops JSON generation before a partial response can reach the connection.</summary>
internal sealed class ClusterResponseBuffer : IBufferWriter<byte>
{
    internal const int MaximumBytes = 4 * 1024 * 1024;
    private readonly ArrayBufferWriter<byte> _buffer = new();

    internal ReadOnlyMemory<byte> Body => _buffer.WrittenMemory;

    public void Advance(int count)
    {
        if (count > MaximumBytes - _buffer.WrittenCount)
            throw new InvalidDataException("Cluster projection exceeds the response limit.");

        _buffer.Advance(count);
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        return sizeHint > MaximumBytes
            ? throw new InvalidDataException("Cluster value exceeds the response limit.")
            : _buffer.GetMemory(sizeHint);
    }

    public Span<byte> GetSpan(int sizeHint = 0) => GetMemory(sizeHint).Span;
}
