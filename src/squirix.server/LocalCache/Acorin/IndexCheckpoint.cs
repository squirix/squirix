using System;
using System.Buffers;
using System.Buffers.Binary;
using System.IO;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Utils;

namespace Squirix.Server.LocalCache.Acorin;

internal static class IndexCheckpoint
{
    private const int DigestSize = 32;

    private const int HeaderSize = 48;
    private const long Magic = 0x5351444845414432;

    private const int TransferBytes = 32768;

    private const long WritebackWindow = 2L << 20;

    internal static void Restore(string stem, SafeFileHandle index, SafeFileHandle values, int buckets, long hashSeed)
    {
        using var input = OpenRecoveryPoint(stem);
        var directoryBytes = 8L * buckets;
        Span<byte> header = stackalloc byte[HeaderSize];
        ReadExactly(input, header[..8], 0);
        if (BinaryPrimitives.ReadInt64LittleEndian(header) != Magic)
            throw new InvalidDataException("Unsupported cold index checkpoint format");
        if (RandomAccess.GetLength(input) != HeaderSize + directoryBytes + DigestSize)
            throw new InvalidDataException("Incomplete checkpoint");
        ReadExactly(input, header, 0);
        if (BinaryPrimitives.ReadInt64LittleEndian(header[32..]) != KeyHasher.AlgorithmId || BinaryPrimitives.ReadInt64LittleEndian(header[40..]) != hashSeed)
            throw new InvalidDataException("Cold index hash algorithm or seed mismatch");
        var end = BinaryPrimitives.ReadInt64LittleEndian(header[16..]);
        var valueEnd = BinaryPrimitives.ReadInt64LittleEndian(header[24..]);
        if (BinaryPrimitives.ReadInt64LittleEndian(header) != Magic || BinaryPrimitives.ReadInt64LittleEndian(header[8..]) != buckets || end < directoryBytes ||
            end > RandomAccess.GetLength(index) || valueEnd < 0 || valueEnd > RandomAccess.GetLength(values))
            throw new InvalidDataException("Invalid checkpoint bounds");

        ValidateChecksum(input, header, directoryBytes);
        TransferDirectory(input, index, directoryBytes, null, true);
        RandomAccess.SetLength(index, end);
        RandomAccess.SetLength(values, valueEnd);
    }

    internal static void Save(string stem, SafeFileHandle index, SafeFileHandle values, int buckets, long hashSeed)
    {
        var name = stem + ".commit";
        var temp = name + ".pending";
        Span<byte> header = stackalloc byte[HeaderSize];
        BinaryPrimitives.WriteInt64LittleEndian(header, Magic);
        BinaryPrimitives.WriteInt64LittleEndian(header[8..], buckets);
        BinaryPrimitives.WriteInt64LittleEndian(header[16..], RandomAccess.GetLength(index));
        BinaryPrimitives.WriteInt64LittleEndian(header[24..], RandomAccess.GetLength(values));
        BinaryPrimitives.WriteInt64LittleEndian(header[32..], KeyHasher.AlgorithmId);
        BinaryPrimitives.WriteInt64LittleEndian(header[40..], hashSeed);
        using (var output = FileEx.OpenPrivate(temp, FileMode.Create, FileAccess.Write, FileShare.None))
        using (var checksum = IncrementalHash.CreateHash(HashAlgorithmName.SHA256))
        {
            RandomAccess.Write(output, header, 0);
            checksum.AppendData(header);
            var directoryBytes = 8L * buckets;
            TransferDirectory(index, output, directoryBytes, checksum, false);
            Span<byte> digest = stackalloc byte[DigestSize];
            _ = checksum.GetHashAndReset(digest);
            RandomAccess.Write(output, digest, HeaderSize + directoryBytes);
            RandomAccess.FlushToDisk(output);
        }

        GenerationPublisher.Replace(temp, name);
    }

    [DllImport("libc", EntryPoint = "posix_fadvise")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    private static extern int Advise(SafeFileHandle fd, long offset, long length, int advice);

    private static SafeFileHandle OpenRecoveryPoint(string stem)
    {
        var path = stem + ".commit";
        try
        {
            return File.OpenHandle(path);
        }
        catch (FileNotFoundException exception)
        {
            throw new InvalidDataException($"No recovery point was published for '{stem}'. Call CreateRecoveryPoint before closing a store that must be reopened.", exception);
        }
    }

    private static void ThrottleDirtyWrites(SafeFileHandle output, long end, ref long completed)
    {
        if (end - completed < WritebackWindow)
            return;
        var length = (end - completed) / WritebackWindow * WritebackWindow;
        if (OperatingSystem.IsLinux() && Environment.Is64BitProcess)
        {
            try
            {
                // Write and wait for this bounded range. The final durable fsync still covers the whole file.
                if (SyncRange(output, completed, length, 7) != 0)
                    RandomAccess.FlushToDisk(output);
                _ = Advise(output, completed, length, 4);
            }
            catch (EntryPointNotFoundException)
            {
                RandomAccess.FlushToDisk(output);
            }
        }
        else
        {
            RandomAccess.FlushToDisk(output);
        }

        completed += length;
    }

    private static void ReadExactly(SafeFileHandle file, Span<byte> dest, long pos)
    {
        while (!dest.IsEmpty)
        {
            var got = RandomAccess.Read(file, dest, pos);
            if (got <= 0)
                throw new EndOfStreamException();
            dest = dest[got..];
            pos += got;
        }
    }

    [DllImport("libc", EntryPoint = "sync_file_range", SetLastError = true)]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    private static extern int SyncRange(SafeFileHandle fd, long offset, long length, uint flags);

    private static void TransferDirectory(SafeFileHandle input, SafeFileHandle output, long directoryBytes, IncrementalHash? checksum, bool restore)
    {
        var buffer = ArrayPool<byte>.Shared.Rent(TransferBytes);
        try
        {
            var sourceStart = restore ? HeaderSize : 0;
            var targetStart = restore ? 0 : HeaderSize;
            long completed = 0;
            for (long pos = 0; pos < directoryBytes;)
            {
                var count = int.CreateTruncating(Math.Min(TransferBytes, directoryBytes - pos));
                var block = buffer.AsSpan(0, count);
                ReadExactly(input, block, sourceStart + pos);
                RandomAccess.Write(output, block, targetStart + pos);
                checksum?.AppendData(block);
                pos += count;
                ThrottleDirtyWrites(output, targetStart + pos, ref completed);
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    private static void ValidateChecksum(SafeFileHandle input, ReadOnlySpan<byte> header, long directoryBytes)
    {
        using var checksum = IncrementalHash.CreateHash(HashAlgorithmName.SHA256);
        checksum.AppendData(header);
        var buffer = ArrayPool<byte>.Shared.Rent(TransferBytes);
        try
        {
            for (long pos = 0; pos < directoryBytes;)
            {
                var count = int.CreateTruncating(Math.Min(TransferBytes, directoryBytes - pos));
                var block = buffer.AsSpan(0, count);
                ReadExactly(input, block, HeaderSize + pos);
                checksum.AppendData(block);
                pos += count;
            }
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }

        Span<byte> expected = stackalloc byte[DigestSize];
        Span<byte> actual = stackalloc byte[DigestSize];
        ReadExactly(input, expected, HeaderSize + directoryBytes);
        _ = checksum.GetHashAndReset(actual);
        if (!CryptographicOperations.FixedTimeEquals(expected, actual))
            throw new InvalidDataException("Invalid head checksum");
    }
}
