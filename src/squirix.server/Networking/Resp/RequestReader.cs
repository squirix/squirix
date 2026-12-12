using System;
using System.Buffers;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;

namespace Squirix.Server.Networking.Resp;

internal sealed class RequestReader
{
    internal const int MaxBulkBytes = EntryLimits.MaxRespBulkBytes;
    internal const int MaxFrameBytes = MaxBulkBytes + (16 * 1024);
    internal const int MaxArguments = 8;

    private const byte Cr = 13;
    private const byte Lf = 10;
    private const int InitialBufferBytes = 4096;
    private const int MaxReadAheadBytes = 64 * 1024;
    private readonly Range[] _arguments = new Range[MaxArguments];
    private byte[] _buffer = new byte[InitialBufferBytes];
    private byte[]? _workingBuffer;
    private int _minimumFrameBytes;
    private int _start;
    private int _end;
    private int _frameBytes;

    private ValueReadBuffer? _readBuffer;

    internal ValueReadBuffer ReadBuffer => _readBuffer ??= new ValueReadBuffer();

    internal bool HasFollowingBytes => _end - _start > _frameBytes;

    internal int Count { get; private set; }

    private int Capacity => Math.Min(_buffer.Length, MaxFrameBytes);

    /// <summary>Gets an argument slice valid until the next request is read.</summary>
    /// <param name="index">The zero-based argument position.</param>
    internal ReadOnlyMemory<byte> this[int index] => _buffer.AsMemory(_start, _frameBytes)[_arguments[index]];

    internal bool IsCommand(int index, ReadOnlySpan<byte> command) => Ascii.EqualsIgnoreCase(this[index].Span, command);

    internal async ValueTask<ParseStatus> ReadAsync(Stream stream, CancellationToken cancellationToken)
    {
        AdvanceFrame();

        PrepareReadBuffer();

        while (true)
        {
            var status = ParseFrame();
            if (status != ParseStatus.NeedMoreData)
                return status;

            if (!TryMakeReadSpace())
                return ParseStatus.Invalid;
            var read = await stream.ReadAsync(_buffer.AsMemory(_end, Capacity - _end), cancellationToken).ConfigureAwait(false);
            if (read == 0)
                return _end == _start ? ParseStatus.EndOfStream : ParseStatus.Invalid;

            AppendBytes(read);
        }
    }

    internal ParseStatus ReadBuffered(Stream stream)
    {
        AdvanceFrame();
        if (_start == _end)
            return ParseStatus.NeedMoreData;

        var status = ParseFrame();
        if (status != ParseStatus.NeedMoreData || stream is not System.Net.Sockets.NetworkStream { DataAvailable: true } network)
            return status;

        if (!TryMakeReadSpace())
            return ParseStatus.Invalid;

        AppendBytes(network.Read(_buffer.AsSpan(_end, Capacity - _end)));
        return ParseFrame();
    }

    internal void ReleaseOverflow()
    {
        if (_workingBuffer == null)
            return;

        ArrayPool<byte>.Shared.Return(_buffer, true);
        _buffer = _workingBuffer;
        _workingBuffer = null;
    }

    private static ParseStatus ReadHeader(ReadOnlySpan<byte> bytes, ref int position, byte prefix, int maximum, out int length)
    {
        length = 0;
        if (position == bytes.Length)
            return ParseStatus.NeedMoreData;
        if (bytes[position++] != prefix)
            return ParseStatus.Invalid;

        var start = position;
        while (position < bytes.Length)
        {
            var next = bytes[position++];
            if (next == Cr)
                return ReadTerminator(bytes, ref position, start);

            var digit = next - '0';
            if (digit is < 0 or > 9 || position - start > 7)
                return ParseStatus.Invalid;
            length = (length * 10) + digit;
            if (length > maximum)
                return ParseStatus.Invalid;
        }

        return ParseStatus.NeedMoreData;
    }

    private static ParseStatus ReadTerminator(ReadOnlySpan<byte> bytes, ref int position, int start)
    {
        if (position == bytes.Length)
            return ParseStatus.NeedMoreData;

        var valid = position - start > 1 && bytes[position++] == Lf;
        return valid ? ParseStatus.Done : ParseStatus.Invalid;
    }

    private ParseStatus ReadBulk(ReadOnlySpan<byte> bytes, ref int position, out Range argument)
    {
        argument = default;
        var status = ReadHeader(bytes, ref position, "$"u8[0], MaxBulkBytes, out var length);
        if (status != ParseStatus.Done)
            return status;

        var payloadEnd = position + length;
        if (payloadEnd + 2 > MaxFrameBytes)
            return ParseStatus.Invalid;
        if (payloadEnd + 2 > bytes.Length)
        {
            _minimumFrameBytes = payloadEnd + 2;
            return ParseStatus.NeedMoreData;
        }

        if (bytes[payloadEnd] != Cr || bytes[payloadEnd + 1] != Lf)
            return ParseStatus.Invalid;

        argument = position..payloadEnd;
        position = payloadEnd + 2;
        return ParseStatus.Done;
    }

    private void AdvanceFrame()
    {
        _start += _frameBytes;
        _frameBytes = 0;
        Count = 0;
    }

    private void AppendBytes(int count) => _end += count;

    private void ResetWindow(int count)
    {
        _start = 0;
        _end = count;
    }

    private void PrepareReadBuffer()
    {
        if (_start == _end)
        {
            if (_workingBuffer != null)
                ReleaseOverflow();
            else if (_end == _buffer.Length && _buffer.Length < MaxReadAheadBytes)
                _buffer = new byte[_buffer.Length * 2];
            ResetWindow(0);
        }
    }

    private ParseStatus ParseFrame()
    {
        _minimumFrameBytes = 0;
        var bytes = _buffer.AsSpan(_start, _end - _start);
        var position = 0;
        var status = ReadHeader(bytes, ref position, "*"u8[0], MaxArguments, out var count);
        if (status != ParseStatus.Done)
            return status;
        if (count == 0)
            return ParseStatus.Invalid;

        for (var index = 0; index < count; index++)
        {
            status = ReadBulk(bytes, ref position, out _arguments[index]);
            if (status != ParseStatus.Done)
                return status;
        }

        Count = count;
        _frameBytes = position;
        return ParseStatus.Done;
    }

    private bool TryMakeReadSpace()
    {
        if (_end < Capacity)
            return true;

        var pending = _end - _start;
        if (pending == MaxFrameBytes)
            return false;
        if (_start != 0)
        {
            // A full read containing complete commands is a signal to read more of the next pipeline.
            var destination = _buffer.Length < MaxReadAheadBytes ? new byte[_buffer.Length * 2] : _buffer;
            _buffer.AsSpan(_start, pending).CopyTo(destination);
            _buffer = destination;
            ResetWindow(pending);
            return true;
        }

        if (_minimumFrameBytes > MaxReadAheadBytes || _buffer.Length >= MaxReadAheadBytes)
            GrowOverflow();
        else
            Array.Resize(ref _buffer, _buffer.Length * 2);
        return true;
    }

    private void GrowOverflow()
    {
        // Avoid intermediate arrays for a large bulk. Bound the first rental even for a maximum-size declaration.
        var size = Math.Min(MaxFrameBytes, Math.Max(2 * MaxReadAheadBytes, _buffer.Length * 2));
        var next = ArrayPool<byte>.Shared.Rent(size);
        _buffer.AsSpan(0, _end).CopyTo(next);
        if (_workingBuffer == null)
            _workingBuffer = _buffer;
        else
            ArrayPool<byte>.Shared.Return(_buffer, true);
        _buffer = next;
    }
}
