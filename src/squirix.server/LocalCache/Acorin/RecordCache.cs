using System;
using System.Buffers.Binary;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.IO.Compression;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Text.Json.Serialization;
using System.Threading;

namespace Squirix.Server.LocalCache.Acorin;

internal sealed class RecordCache : IDisposable
{
    private const int ChunkBytes = 1 << 20;

    private const int ImageSize = Page + (Page / 32);
    private const int Page = 4096;

    private const int StagingCount = 16;

    private readonly int _capacity;

    private readonly byte[]?[] _chunks;

    private readonly Entry[] _directory;

    private readonly Lock _gate = new();

    private readonly byte[] _scratch = new byte[ImageSize + 64];

    private readonly Staging[] _staging;

    private readonly bool _useLz4;

    private long _allocatedPoolBytes;

    private long _compressed;

    private long _end;

    private long _hits;

    private long _images;

    private long _physical;

    internal RecordCache(int bytes, bool allowNativeCompression = true)
    {
        _capacity = bytes;
        _useLz4 = allowNativeCompression && OperatingSystem.IsLinux() && Lz4.Available;
        _directory = new Entry[DirectoryLength(bytes)];
        _staging = new Staging[StagingCount];
        for (var i = 0; i < _staging.Length; i++)
            _staging[i] = new Staging();
        _chunks = new byte[]?[(bytes + ChunkBytes - 1) / ChunkBytes];
    }

    internal long Hits => _hits;

    internal Statistics Stats => new(_hits, _images, _compressed, _physical, _capacity, _allocatedPoolBytes);

    internal long Writes { get; private set; }

    public void Dispose() => Array.Clear(_chunks);

    internal static long Charge(int bytes) => bytes + (24L * DirectoryLength(bytes)) + (StagingCount * (ImageSize + 96L)) + (2 * ImageSize) + 4096;

    internal void Add(long position, ReadOnlySpan<byte> record)
    {
        var offset = int.CreateTruncating(position & (Page - 1));
        if (record.Length < 40 || offset + record.Length > Page)
            return;
        var tag = position / Page;
        lock (_gate)
        {
            var slot = _staging[int.CreateTruncating(tag & (StagingCount - 1))];
            if (slot.Tag > tag)
                return;
            if (slot.Tag != tag)
            {
                if (slot.Tag >= 0)
                    Seal(slot);
                Array.Clear(slot.Image);
                slot.Tag = tag;
            }

            record.CopyTo(slot.Image.AsSpan(offset));
            slot.Image[Page + (offset / 32)] = byte.CreateTruncating(1 + (offset % 32));
            Writes++;
        }
    }

    internal int Read(long position, Span<byte> output)
    {
        var tag = position / Page;
        var offset = int.CreateTruncating(position & (Page - 1));
        int count;
        scoped Span<byte> stored;
        lock (_gate)
        {
            var slot = _staging[int.CreateTruncating(tag & (StagingCount - 1))];
            if (slot.Tag == tag)
                return CopyRecord(slot.Image, offset, output);
            var entry = _directory[int.CreateTruncating(tag & (_directory.Length - 1))];
            if (entry.Tag != tag || entry.Count == 0 || entry.Start < _end - _capacity)
                return 0;
            count = entry.Count;
            stored = stackalloc byte[count];
            ReadPool(int.CreateTruncating(entry.Start % _capacity), stored);
        }

        if (count == ImageSize)
            return CopyRecord(stored, offset, output);
        Span<byte> image = stackalloc byte[ImageSize];
        if (_useLz4)
        {
            if (Lz4.Decompress(in MemoryMarshal.GetReference(stored), ref MemoryMarshal.GetReference(image), count, ImageSize) != ImageSize)
                throw new InvalidDataException("Damaged immutable cache image");
        }
        else if (!BrotliDecoder.TryDecompress(stored[..count], image, out var decoded) || decoded != ImageSize)
        {
            throw new InvalidDataException("Damaged immutable cache image");
        }

        return CopyRecord(image, offset, output);
    }

    internal void Reset()
    {
        lock (_gate)
        {
            foreach (var slot in _staging)
                slot.Tag = -1;
            Array.Clear(_directory);
            _end = 0;
        }
    }

    private static int DirectoryLength(int bytes)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(bytes, ImageSize);
        return int.CreateChecked(BitOperations.RoundUpToPowerOf2(uint.CreateTruncating(bytes / 512)));
    }

    [DoesNotReturn]
    private static void ThrowMissingChunk() => throw new InvalidDataException("Missing cache chunk");

    private int ChunkLength(int idx) => Math.Min(ChunkBytes, _capacity - (idx * ChunkBytes));

    private int CopyRecord(ReadOnlySpan<byte> image, int offset, Span<byte> output)
    {
        if (image[Page + (offset / 32)] != 1 + (offset % 32))
            return 0;
        var record = image.Slice(offset, Page - offset);
        var key = BinaryPrimitives.ReadInt32LittleEndian(record[24..]);
        var value = BinaryPrimitives.ReadInt32LittleEndian(record[28..]);
        if (uint.CreateTruncating(key) > 32 || uint.CreateTruncating(value) > 64 || 40 + key + value > record.Length)
            throw new InvalidDataException("Invalid cached record");
        var count = Math.Min(40 + key + value, output.Length);
        record[..count].CopyTo(output);
        _ = Interlocked.Increment(ref _hits);
        return count;
    }

    private void ReadPool(int offset, Span<byte> dst)
    {
        while (!dst.IsEmpty)
        {
            int i = offset / ChunkBytes, start = offset % ChunkBytes, count = Math.Min(dst.Length, ChunkLength(i) - start);
            var chunk = _chunks[i];
            if (chunk == null)
                ThrowMissingChunk();
            chunk.AsSpan(start, count).CopyTo(dst);
            dst = dst[count..];
            offset += count;
        }
    }

    private void Seal(Staging slot)
    {
        int count;
        var image = slot.Image;
        if (_useLz4)
            count = Lz4.Compress(in MemoryMarshal.GetArrayDataReference(image), ref MemoryMarshal.GetArrayDataReference(_scratch), ImageSize, _scratch.Length);
        else if (!BrotliEncoder.TryCompress(image, _scratch, out count, 0, 12))
            count = 0;
        ReadOnlySpan<byte> bytes;
        if (count is > 0 and < ImageSize)
        {
            bytes = _scratch.AsSpan(0, count);
        }
        else
        {
            count = ImageSize;
            bytes = slot.Image;
        }

        var start = int.CreateTruncating(_end % _capacity);
        if (_capacity - start < count)
        {
            _end += _capacity - start;
            start = 0;
        }

        WritePool(start, bytes);
        _directory[int.CreateTruncating(slot.Tag & (_directory.Length - 1))] = new Entry(slot.Tag, _end, count);
        _end += count;
        _images++;
        _compressed += count;
        _physical += ImageSize;
    }

    private void WritePool(int offset, ReadOnlySpan<byte> src)
    {
        while (!src.IsEmpty)
        {
            int i = offset / ChunkBytes, start = offset % ChunkBytes;
            int length = ChunkLength(i), count = Math.Min(src.Length, length - start);
            var chunk = _chunks[i];
            if (chunk == null)
            {
                chunk = GC.AllocateUninitializedArray<byte>(length);
                _chunks[i] = chunk;
                _allocatedPoolBytes += length;
            }

            src[..count].CopyTo(chunk.AsSpan(start, count));
            src = src[count..];
            offset += count;
        }
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct Statistics(
        [property: JsonPropertyName("_hits")] long Hits,
        [property: JsonPropertyName("_images")] long Images,
        [property: JsonPropertyName("_compressed")] long Compressed,
        [property: JsonPropertyName("_physical")] long Physical,
        [property: JsonPropertyName("_capacity")] int Capacity,
        [property: JsonPropertyName("_allocatedPoolBytes")] long AllocatedPoolBytes);

    [StructLayout(LayoutKind.Auto)]
    private readonly record struct Entry(long Tag, long Start, int Count);

    private static class Lz4
    {
        private const string Library = "liblz4.so.1";

        internal static bool Available { get; } = Probe();

        [DllImport(Library, EntryPoint = "LZ4_compress_default")]
        [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
        internal static extern int Compress(in byte src, ref byte dst, int length, int capacity);

        [DllImport(Library, EntryPoint = "LZ4_decompress_safe")]
        [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
        internal static extern int Decompress(in byte src, ref byte dst, int length, int capacity);

        private static bool Probe()
        {
            if (!NativeLibrary.TryLoad(Library, typeof(RecordCache).Assembly, DllImportSearchPath.SafeDirectories, out var library))
                return false;

            try
            {
                return NativeLibrary.TryGetExport(library, "LZ4_compress_default", out _) && NativeLibrary.TryGetExport(library, "LZ4_decompress_safe", out _);
            }
            finally
            {
                NativeLibrary.Free(library);
            }
        }
    }

    private sealed class Staging
    {
        internal byte[] Image { get; } = new byte[ImageSize];

        internal long Tag { get; set; } = -1;
    }
}
