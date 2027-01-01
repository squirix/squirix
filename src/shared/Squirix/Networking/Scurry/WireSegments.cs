using System;
using System.Buffers;
using System.IO;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Networking.Scurry;

/// <summary>Buffers encoded metadata in small blocks and borrows existing value bytes until the send completes.</summary>
internal sealed class WireSegments : IBufferWriter<byte>, IDisposable
{
    private const int ChunkBytes = 1024 * 1024;
    private const int MetadataBytes = 16 * 1024;

    private Segment[]? _segments;
    private int _segmentCount;
    private byte[]? _current;
    private Memory<byte> _frame;
    private Memory<byte> _scratch;
    private int _used;

    internal WireSegments(byte[]? scratch = null)
    {
        _scratch = scratch;
    }

    public void Advance(int count) => _used += count;

    public void Dispose()
    {
        if (_current != null)
            ArrayPool<byte>.Shared.Return(_current, true);

        if (_segments != null)
        {
            for (var i = 0; i < _segmentCount; i++)
            {
                if (_segments[i].Buffer is { } buffer)
                    ArrayPool<byte>.Shared.Return(buffer, true);
            }

            ArrayPool<Segment>.Shared.Return(_segments, true);
            _segments = null;
            _segmentCount = 0;
        }

        _current = null;
        _used = 0;
        _scratch = default;
        _frame = default;
    }

    public ChunkEnumerator GetEnumerator()
    {
        if (_frame.IsEmpty)
            Seal();

        return new ChunkEnumerator(this);
    }

    public Memory<byte> GetMemory(int sizeHint = 0)
    {
        var capacity = Math.Max(1, sizeHint);
        var block = _current ?? _scratch;
        if (block.Length - _used >= capacity)
            return block[_used..];

        Seal();
        _current = ArrayPool<byte>.Shared.Rent(Math.Max(MetadataBytes, capacity));
        return _current;
    }

    public Span<byte> GetSpan(int sizeHint = 0) => GetMemory(sizeHint).Span;

    /// <summary>Reserves a complete ordinary frame for a single TLS write.</summary>
    /// <param name="length">Length of the encoded frame, including its header.</param>
    /// <returns>The writable frame, valid until disposal.</returns>
    internal Memory<byte> ReserveFrame(int length) => _frame = GetMemory(length)[..length];

    internal async ValueTask SendAsync(Stream stream, CancellationToken cancellationToken)
    {
        foreach (var chunk in this)
            await stream.WriteAsync(chunk, cancellationToken).ConfigureAwait(false);
    }

    internal void Write(ReadOnlyMemory<byte> value)
    {
        Seal();
        AddSegment(new Segment(value, null));
    }

    private void AddSegment(in Segment segment)
    {
        var segments = _segments ??= ArrayPool<Segment>.Shared.Rent(4);
        if (_segmentCount == segments.Length)
        {
            var larger = ArrayPool<Segment>.Shared.Rent(checked(segments.Length * 2));
            segments.CopyTo(larger, 0);
            ArrayPool<Segment>.Shared.Return(segments, true);
            _segments = larger;
            segments = larger;
        }

        segments[_segmentCount++] = segment;
    }

    private void Seal()
    {
        if (_current != null)
        {
            AddSegment(new Segment(_current.AsMemory(0, _used), _current));
            _current = null;
        }
        else if (_used != 0)
        {
            AddSegment(new Segment(_scratch[.._used], null));
            _scratch = _scratch[_used..];
        }

        _used = 0;
    }

    internal struct ChunkEnumerator
    {
        private readonly WireSegments _owner;
        private int _index;
        private ReadOnlyMemory<byte> _remaining;

        internal ChunkEnumerator(WireSegments owner)
        {
            _owner = owner;
        }

        public ReadOnlyMemory<byte> Current { get; private set; }

        public bool MoveNext()
        {
            // An ordinary frame is always written in one piece, even when larger than ChunkBytes.
            if (!_owner._frame.IsEmpty)
            {
                Current = _owner._frame;
                return _index++ == 0;
            }

            while (_remaining.IsEmpty)
            {
                if (_index >= _owner._segmentCount)
                    return false;

                _remaining = _owner._segments![_index++].Bytes;
            }

            var count = Math.Min(ChunkBytes, _remaining.Length);
            Current = _remaining[..count];
            _remaining = _remaining[count..];
            return true;
        }
    }

    private readonly record struct Segment(ReadOnlyMemory<byte> Bytes, byte[]? Buffer);
}
