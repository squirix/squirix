using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using System.Threading;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Attributes;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Journaling.Read;

/// <summary>
/// Reads journal frames from a file of known length through a pooled read window, so walking a segment costs one read per window
/// instead of several per frame. Scanning and replay use the same frame boundaries.
/// The reader never reads at or past the known file length and is not thread-safe.
/// </summary>
/// <remarks>
/// With ReadNext, a successful frame's payload is copied into a reader-owned buffer that starts at index zero; that buffer is valid only until the next
/// <see cref="ReadNext" /> call or <see cref="Dispose" />. Nothing returned aliases the window, so refilling it never invalidates a payload.
/// </remarks>
[Mutable]
internal sealed class JournalFrameWindowReader : IDisposable
{
    internal const int DefaultWindowSize = 256 * 1024;

    private readonly long _fileLength;
    private readonly SafeFileHandle _handle;
    private readonly byte[] _window;
    private readonly int _windowSize;
    private int _disposed;
    private byte[]? _payload;
    private int _windowLength;
    private int _windowOffset;
    private long _windowStart;

    internal JournalFrameWindowReader(SafeFileHandle handle, long fileLength, int windowSize = DefaultWindowSize)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(windowSize, JournalFrameEnvelope.HeaderSize);
        _handle = handle;
        _fileLength = fileLength;
        _windowSize = windowSize;
        _window = ArrayPool<byte>.Shared.Rent(windowSize);
    }

    /// <summary>Gets the bytes moved when reclaiming consumed window space.</summary>
    internal long CompactedBytes { get; private set; }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _disposed, 1) != 0)
            return;

        ArrayPool<byte>.Shared.ReturnCleared(_window);
        if (_payload == null)
            return;
        PayloadBuffer.Release(_payload);
        _payload = null;
    }

    /// <summary>Transfers a dedicated buffer to replay only when the entry ends exactly at the array boundary.</summary>
    /// <param name="entry">The decoded put bytes in the current frame.</param>
    /// <returns>The detached array, or null when the reader must keep ownership.</returns>
    internal byte[]? DetachEntryBuffer(ReadOnlySpan<byte> entry)
    {
        if (_payload is not { } buffer || PayloadBuffer.IsPooled(buffer.Length) || entry.Length > buffer.Length || entry != buffer.AsSpan(buffer.Length - entry.Length))
            return null;

        _payload = null;
        return buffer;
    }

    /// <summary>Reads the frame that starts at <paramref name="frameOffset" />.</summary>
    /// <param name="frameOffset">The file offset of the frame length field.</param>
    /// <param name="payloadBuffer">The payload buffer on success, otherwise null; valid until the next call or disposal.</param>
    /// <param name="payloadLength">The declared payload length when the length field was accepted, otherwise zero.</param>
    /// <returns>The frame status and the offset of the next frame on success, or the frame offset otherwise.</returns>
    internal JournalFrameReadResult ReadNext(long frameOffset, out byte[]? payloadBuffer, out int payloadLength)
    {
        payloadBuffer = null;
        var status = ReadHeader(frameOffset, out payloadLength);
        return status switch
        {
            JournalFrameReadStatus.Success when JournalFrameEnvelope.TotalLength(payloadLength) <= _windowSize => ReadFrameFromWindow(frameOffset, payloadLength, out payloadBuffer),
            JournalFrameReadStatus.Success => ReadLargeFrame(frameOffset, payloadLength, out payloadBuffer),
            _ => new JournalFrameReadResult(status, frameOffset),
        };
    }

    /// <summary>Checks the entire frame without retaining its body. Only consume the prefix on success.</summary>
    /// <param name="frameOffset">The file offset of the frame length field.</param>
    /// <param name="prefix">Receives up to the first prefix.Length payload bytes. May be empty.</param>
    /// <param name="payloadLength">The accepted payload length, or zero if the header was invalid.</param>
    /// <returns>The same status and next offset as <see cref="ReadNext" />.</returns>
    internal JournalFrameReadResult ScanNext(long frameOffset, Span<byte> prefix, out int payloadLength)
    {
        var status = ReadHeader(frameOffset, out payloadLength);
        if (status != JournalFrameReadStatus.Success)
            return new JournalFrameReadResult(status, frameOffset);

        var position = frameOffset + JournalFrameEnvelope.HeaderSize;
        var remaining = payloadLength;
        var crc = Crc32C.InitialValue;
        while (remaining > 0)
        {
            // Consume whatever is buffered before refilling, even when the prefix spans windows.
            if (Fill(position, 1) == 0)
                return new JournalFrameReadResult(JournalFrameReadStatus.TruncatedPayload, frameOffset);

            var chunk = _window.AsSpan(_windowOffset, Math.Min(_windowLength, remaining));
            var copied = Math.Min(prefix.Length, chunk.Length);
            chunk[..copied].CopyTo(prefix);
            prefix = prefix[copied..];
            crc = Crc32C.Append(crc, chunk);
            position += chunk.Length;
            remaining -= chunk.Length;
        }

        if (Fill(position, JournalFrameEnvelope.FooterSize) < JournalFrameEnvelope.FooterSize)
            return new JournalFrameReadResult(JournalFrameReadStatus.TruncatedChecksum, frameOffset);

        var expected = BinaryPrimitives.ReadUInt32LittleEndian(_window.AsSpan(_windowOffset));
        return Crc32C.Finalize(crc) == expected
            ? new JournalFrameReadResult(JournalFrameReadStatus.Success, position + JournalFrameEnvelope.FooterSize)
            : new JournalFrameReadResult(JournalFrameReadStatus.ChecksumMismatch, frameOffset);
    }

    private static bool ChecksumMatches(ReadOnlySpan<byte> payload, ReadOnlySpan<byte> checksumBytes) =>
        Crc32C.Compute(payload) == BinaryPrimitives.ReadUInt32LittleEndian(checksumBytes);

    private byte[] EnsurePayloadBuffer(int length)
    {
        if (_payload != null && _payload.Length >= length)
            return _payload;

        if (_payload != null)
            PayloadBuffer.Release(_payload);

        _payload = PayloadBuffer.Rent(Math.Max(length, 1));
        return _payload;
    }

    /// <summary>Starts the window at <paramref name="offset" /> and returns how many of the first <paramref name="count" /> bytes exist there.</summary>
    /// <param name="offset">The file offset the window must start at.</param>
    /// <param name="count">The number of bytes wanted; not greater than the window size.</param>
    /// <returns>The number of bytes available at <paramref name="offset" />, at most <paramref name="count" />, bounded by the file length.</returns>
    private int Fill(long offset, int count)
    {
        var wanted = int.CreateTruncating(Math.Min(count, Math.Max(_fileLength - offset, 0)));
        if (wanted == 0)
            return 0;

        SlideTo(offset);
        if (_windowLength < wanted && _windowOffset > 0)
        {
            _window.AsSpan(_windowOffset, _windowLength).CopyTo(_window);
            CompactedBytes += _windowLength;
            _windowOffset = 0;
        }

        while (_windowLength < wanted)
        {
            var space = int.CreateTruncating(Math.Min(_windowSize - _windowLength, _fileLength - (_windowStart + _windowLength)));
            var read = RandomAccess.Read(_handle, _window.AsSpan(_windowLength, space), _windowStart + _windowLength);
            if (read == 0)
                break;

            _windowLength += read;
        }

        return Math.Min(wanted, _windowLength);
    }

    private JournalFrameReadStatus ReadHeader(long frameOffset, out int payloadLength)
    {
        ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
        payloadLength = 0;
        var available = Fill(frameOffset, JournalFrameEnvelope.HeaderSize);
        if (available < JournalFrameEnvelope.HeaderSize)
            return available == 0 ? JournalFrameReadStatus.EndOfFile : JournalFrameReadStatus.TruncatedHeader;

        var declared = BinaryPrimitives.ReadInt32LittleEndian(_window.AsSpan(_windowOffset));
        if (declared is < 0 or > JournalSegmentLimits.MaxFramePayloadBytes)
            return JournalFrameReadStatus.OversizedFrame;

        payloadLength = declared;
        return declared > _fileLength - frameOffset - JournalFrameEnvelope.HeaderSize
            ? JournalFrameReadStatus.TruncatedPayload
            : JournalFrameReadStatus.Success;
    }

    private JournalFrameReadResult ReadFrameFromWindow(long frameOffset, int declared, out byte[]? payloadBuffer)
    {
        payloadBuffer = null;
        var total = JournalFrameEnvelope.TotalLength(declared);
        var available = Fill(frameOffset, total);
        if (available < JournalFrameEnvelope.HeaderSize + declared)
            return new JournalFrameReadResult(JournalFrameReadStatus.TruncatedPayload, frameOffset);

        if (available < total)
            return new JournalFrameReadResult(JournalFrameReadStatus.TruncatedChecksum, frameOffset);

        var payload = _window.AsSpan(_windowOffset + JournalFrameEnvelope.HeaderSize, declared);
        if (!ChecksumMatches(payload, _window.AsSpan(_windowOffset + JournalFrameEnvelope.HeaderSize + declared, JournalFrameEnvelope.FooterSize)))
            return new JournalFrameReadResult(JournalFrameReadStatus.ChecksumMismatch, frameOffset);

        var buffer = EnsurePayloadBuffer(declared);
        payload.CopyTo(buffer);
        payloadBuffer = buffer;
        return new JournalFrameReadResult(JournalFrameReadStatus.Success, frameOffset + total);
    }

    /// <summary>Reads a frame that does not fit the window straight into the payload buffer.</summary>
    /// <param name="frameOffset">The file offset of the frame length field.</param>
    /// <param name="declared">The accepted declared payload length.</param>
    /// <param name="payloadBuffer">The payload buffer on success, otherwise null.</param>
    /// <returns>The frame status and the offset of the next frame on success, or the frame offset otherwise.</returns>
    private JournalFrameReadResult ReadLargeFrame(long frameOffset, int declared, out byte[]? payloadBuffer)
    {
        payloadBuffer = null;
        var buffer = EnsurePayloadBuffer(declared);
        var payload = buffer.AsSpan(0, declared);
        var payloadOffset = frameOffset + JournalFrameEnvelope.HeaderSize;
        if (!TryReadExact(payload, payloadOffset))
            return new JournalFrameReadResult(JournalFrameReadStatus.TruncatedPayload, frameOffset);

        Span<byte> checksumBytes = stackalloc byte[JournalFrameEnvelope.FooterSize];
        if (!TryReadExact(checksumBytes, payloadOffset + declared))
            return new JournalFrameReadResult(JournalFrameReadStatus.TruncatedChecksum, frameOffset);

        if (!ChecksumMatches(payload, checksumBytes))
            return new JournalFrameReadResult(JournalFrameReadStatus.ChecksumMismatch, frameOffset);

        payloadBuffer = buffer;
        return new JournalFrameReadResult(JournalFrameReadStatus.Success, payloadOffset + declared + JournalFrameEnvelope.FooterSize);
    }

    /// <summary>Moves the window start to <paramref name="offset" />, keeping the bytes already read when the offset lies inside the window.</summary>
    /// <param name="offset">The file offset the window must start at.</param>
    private void SlideTo(long offset)
    {
        var windowEnd = _windowStart + _windowLength;
        if (offset < _windowStart || offset > windowEnd)
        {
            _windowStart = offset;
            _windowLength = 0;
            _windowOffset = 0;
            return;
        }

        var shift = int.CreateTruncating(offset - _windowStart);
        if (shift == 0)
            return;

        _windowOffset += shift;
        _windowLength -= shift;
        _windowStart = offset;
    }

    private bool TryReadExact(Span<byte> buffer, long offset)
    {
        if (offset + buffer.Length > _fileLength)
            return false;

        var total = 0;
        while (total < buffer.Length)
        {
            var read = RandomAccess.Read(_handle, buffer[total..], offset + total);
            if (read == 0)
                break;

            total += read;
        }

        return total == buffer.Length;
    }
}
