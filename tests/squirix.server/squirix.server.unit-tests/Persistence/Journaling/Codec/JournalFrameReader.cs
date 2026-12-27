using System;
using System.Buffers.Binary;
using System.IO;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Utils;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Codec;

/// <summary>Independent per-frame reference for the production window reader and recovery scanner.</summary>
internal static class JournalFrameReader
{
    /// <summary>Reads the frame at <paramref name="frameOffset" /> and verifies its checksum.</summary>
    /// <param name="handle">The segment file handle.</param>
    /// <param name="frameOffset">The offset of the frame length field.</param>
    /// <param name="fileLength">The segment length in bytes; a frame whose declared extent passes it is truncated.</param>
    /// <param name="rentedBuffer">The rented buffer holding the payload on success; otherwise <see langword="null" />.</param>
    /// <param name="payloadLength">The declared payload length when the length field was valid.</param>
    /// <returns>The read status and the offset of the next frame.</returns>
    internal static JournalFrameReadResult ReadNext(SafeFileHandle handle, long frameOffset, long fileLength, out byte[]? rentedBuffer, out int payloadLength)
    {
        rentedBuffer = null;
        payloadLength = 0;

        Span<byte> lengthBytes = stackalloc byte[JournalFrameEnvelope.HeaderSize];
        var headerRead = ReadAtLeast(handle, lengthBytes, frameOffset);
        return headerRead switch
        {
            0 => new JournalFrameReadResult(JournalFrameReadStatus.EndOfFile, frameOffset),
            < JournalFrameEnvelope.HeaderSize => new JournalFrameReadResult(JournalFrameReadStatus.TruncatedHeader, frameOffset),
            _ => ReadNextFromValidStreamHeader(handle, frameOffset, fileLength, lengthBytes, out rentedBuffer, out payloadLength),
        };
    }

    private static int ReadAtLeast(SafeFileHandle handle, Span<byte> buffer, long offset)
    {
        var total = ReadAtMost(handle, buffer, offset);
        while (total > 0 && total < buffer.Length)
        {
            var next = RandomAccess.Read(handle, buffer[total..], offset + total);
            if (next == 0)
                break;

            total += next;
        }

        return total;
    }

    /// <summary>Reads up to <paramref name="buffer.Length" /> bytes at <paramref name="offset" /> and returns the number of bytes read.</summary>
    /// <param name="handle">The file handle to read from.</param>
    /// <param name="buffer">The span to fill partially.</param>
    /// <param name="offset">The file offset to start reading at.</param>
    /// <returns>The number of bytes read; zero at the end of the file.</returns>
    private static int ReadAtMost(SafeFileHandle handle, Span<byte> buffer, long offset)
    {
        var total = 0;
        while (total < buffer.Length)
        {
            var read = RandomAccess.Read(handle, buffer[total..], offset + total);
            if (read == 0)
                break;

            total += read;
        }

        return total;
    }

    private static JournalFrameReadResult ReadNextFromValidStreamHeader(
        SafeFileHandle handle,
        long offset,
        long fileLength,
        ReadOnlySpan<byte> lengthBytes,
        out byte[]? buffer,
        out int length)
    {
        buffer = null;
        length = 0;

        var declaredPayloadLength = BinaryPrimitives.ReadInt32LittleEndian(lengthBytes);
        if (declaredPayloadLength is < 0 or > JournalSegmentLimits.MaxFramePayloadBytes)
            return new JournalFrameReadResult(JournalFrameReadStatus.OversizedFrame, offset);

        length = declaredPayloadLength;
        if (offset + JournalFrameEnvelope.HeaderSize + length > fileLength)
            return new JournalFrameReadResult(JournalFrameReadStatus.TruncatedPayload, offset);

        var rented = PayloadBuffer.Rent(Math.Max(length, 1));
        try
        {
            var payload = rented.AsSpan(0, length);
            if (!TryReadExact(handle, payload, offset + JournalFrameEnvelope.HeaderSize))
                return new JournalFrameReadResult(JournalFrameReadStatus.TruncatedPayload, offset);

            Span<byte> checksumBytes = stackalloc byte[JournalFrameEnvelope.FooterSize];
            if (!TryReadExact(handle, checksumBytes, offset + JournalFrameEnvelope.HeaderSize + length))
                return new JournalFrameReadResult(JournalFrameReadStatus.TruncatedChecksum, offset);

            var expectedChecksum = BinaryPrimitives.ReadUInt32LittleEndian(checksumBytes);
            var actualChecksum = Crc32C.Compute(payload);
            if (actualChecksum != expectedChecksum)
                return new JournalFrameReadResult(JournalFrameReadStatus.ChecksumMismatch, offset);

            buffer = rented;
            return new JournalFrameReadResult(JournalFrameReadStatus.Success, offset + JournalFrameEnvelope.TotalLength(length));
        }
        finally
        {
            if (buffer == null)
                PayloadBuffer.Release(rented);
        }
    }

    private static bool TryReadExact(SafeFileHandle handle, Span<byte> buffer, long offset) => ReadAtMost(handle, buffer, offset) == buffer.Length;
}
