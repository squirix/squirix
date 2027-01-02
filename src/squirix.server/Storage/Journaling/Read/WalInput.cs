using System;
using System.Buffers;
using System.IO;
using Microsoft.Win32.SafeHandles;

namespace Squirix.Server.Storage.Journaling.Read;

/// <summary>Bounded sequential input over a stable file extent or a caller-owned stream.</summary>
internal sealed class WalInput : IDisposable
{
    private const int WindowSize = 256 * 1024;

    [System.Diagnostics.CodeAnalysis.SuppressMessage("Usage", "CA2213", Justification = "The caller retains ownership of the supplied stream.")]
    private readonly Stream? _source;
    private readonly SafeFileHandle? _handle;
    private byte[]? _buffer;
    private long _start;
    private int _available;

    internal WalInput(Stream source)
    {
        _source = source;
        Length = source.Length;
    }

    internal WalInput(string path)
    {
        _handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite | FileShare.Delete, FileOptions.SequentialScan);
        try
        {
            Length = RandomAccess.GetLength(_handle);
            _buffer = ArrayPool<byte>.Shared.Rent(Convert.ToInt32(Math.Min(Length, WindowSize)));
        }
        catch
        {
            _handle.Dispose();
            throw;
        }
    }

    internal long Length { get; }

    internal long Position { get; set; }

    public void Dispose()
    {
        _handle?.Dispose();
        if (_buffer != null)
        {
            ArrayPool<byte>.Shared.ReturnCleared(_buffer);
            _buffer = null;
        }
    }

    internal void ReadExactly(Span<byte> bytes)
    {
        if (_source != null)
        {
            _source.Position = Position;
            _source.ReadExactly(bytes);
            Position += bytes.Length;
            return;
        }

        while (!bytes.IsEmpty)
        {
            var chunk = ReadWindow(bytes.Length);
            chunk.CopyTo(bytes);
            bytes = bytes[chunk.Length..];
        }
    }

    /// <summary>Consumes bytes from the current input window without copying them.</summary>
    /// <param name="maximum">Maximum number of bytes to consume.</param>
    /// <returns>A span valid only until the next read or disposal.</returns>
    /// <exception cref="EndOfStreamException">No more bytes are available.</exception>
    internal ReadOnlySpan<byte> ReadWindow(int maximum)
    {
        if (Position < _start || Position >= _start + _available)
        {
            _start = Position;
            _buffer ??= ArrayPool<byte>.Shared.Rent(WindowSize);
            var destination = _buffer.AsSpan(0, Convert.ToInt32(Math.Min(Length - Position, _buffer.Length)));
            if (_source != null)
            {
                _source.Position = Position;
                _available = _source.Read(destination);
            }
            else
            {
                _available = RandomAccess.Read(_handle!, destination, Position);
            }

            if (_available == 0)
                throw new EndOfStreamException();
        }

        var offset = Convert.ToInt32(Position - _start);
        var count = Math.Min(maximum, _available - offset);
        Position += count;
        return _buffer.AsSpan(offset, count);
    }
}
