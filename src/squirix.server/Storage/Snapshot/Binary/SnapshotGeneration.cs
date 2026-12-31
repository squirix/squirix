using System;
using System.Buffers.Binary;
using System.IO;
using System.Threading;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Snapshot.Binary;

/// <summary>Fixed-size directory of immutable sorted partitions. The ledger selects the directory.</summary>
internal sealed class SnapshotGeneration
{
    internal const int Width = 32;
    private const int Size = 20 + (Width * 20) + 4;

    internal SnapshotGeneration(string path, ulong through)
    {
        Path = path;
        Through = through;
    }

    internal string Path { get; }

    internal ulong Through { get; }

    internal Partition[] Parts { get; } = new Partition[Width];

    internal static string PartPath(string root, int number) => root + ".part" + InvariantDigitStrings.Format(number);

    internal static SnapshotGeneration? Read(string path)
    {
        using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete);
        Span<byte> bytes = stackalloc byte[Size];
        var read = 0;
        while (read < Size)
        {
            var count = RandomAccess.Read(handle, bytes[read..], read);
            if (count == 0)
                break;

            read += count;
        }

        if (!IsGeneration(bytes[..read]))
            return null;

        if (read >= 8 && BinaryPrimitives.ReadInt32LittleEndian(bytes[4..]) != 1)
            throw new UnsupportedSnapshotVersionException("Unsupported snapshot generation version.");

        if (read != Size || RandomAccess.GetLength(handle) != Size ||
            Crc32C.Compute(bytes[..^4]) != BinaryPrimitives.ReadUInt32LittleEndian(bytes[^4..]))
            throw new InvalidDataException("Invalid snapshot generation directory.");

        var index = SnapshotFileName.ParseIndex(System.IO.Path.GetFileName(path));
        if (index <= 0 || BinaryPrimitives.ReadInt32LittleEndian(bytes[8..]) != index)
            throw new InvalidDataException("Snapshot generation index mismatch.");

        var generation = new SnapshotGeneration(path, BinaryPrimitives.ReadUInt64LittleEndian(bytes[12..]));
        for (var i = 0; i < Width; i++)
        {
            var slot = bytes[(20 + (20 * i))..];
            var part = new Partition(
                BinaryPrimitives.ReadInt32LittleEndian(slot),
                BinaryPrimitives.ReadInt32LittleEndian(slot[4..]),
                BinaryPrimitives.ReadUInt32LittleEndian(slot[8..]),
                BinaryPrimitives.ReadInt64LittleEndian(slot[12..]));
            if (part.Index < 0 || part.Index > index || part.Count < 0 || (part.Count == 0) != (part.Index == 0))
                throw new InvalidDataException("Invalid snapshot partition reference.");

            generation.Parts[i] = part;
        }

        return generation;
    }

    internal string Resolve(int number) => PartPath(SnapshotFileName.BuildPath(System.IO.Path.GetDirectoryName(Path)!, Parts[number].Index), number);

    internal void Publish(int index, Action<string, bool>? observeSync, CancellationToken token)
    {
        Span<byte> bytes = stackalloc byte[Size];
        "SQPG"u8.CopyTo(bytes);
        BinaryPrimitives.WriteInt32LittleEndian(bytes[4..], 1);
        BinaryPrimitives.WriteInt32LittleEndian(bytes[8..], index);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[12..], Through);
        for (var i = 0; i < Width; i++)
        {
            var slot = bytes[(20 + (20 * i))..];
            var part = Parts[i];
            BinaryPrimitives.WriteInt32LittleEndian(slot, part.Index);
            BinaryPrimitives.WriteInt32LittleEndian(slot[4..], part.Count);
            BinaryPrimitives.WriteUInt32LittleEndian(slot[8..], part.Checksum);
            BinaryPrimitives.WriteInt64LittleEndian(slot[12..], part.EarliestExpiry);
        }

        BinaryPrimitives.WriteUInt32LittleEndian(bytes[^4..], Crc32C.Compute(bytes[..^4]));
        var temp = Path + ".tmp";
        try
        {
            token.ThrowIfCancellationRequested();
            using (var file = FileEx.OpenPrivate(temp, FileMode.Create, FileAccess.Write))
            {
                RandomAccess.Write(file, bytes, 0);
                observeSync?.Invoke(temp, false);
                SnapshotDurability.Flush(file);
                observeSync?.Invoke(temp, true);
            }

            _ = FileEx.PublishFile(temp, Path, TimeProvider.System, observeSync);
            if (Read(Path) == null)
                throw new InvalidDataException("Missing snapshot directory.");
        }
        finally
        {
            _ = FileEx.TryDeleteFile(temp);
        }
    }

    private static bool IsGeneration(ReadOnlySpan<byte> header)
    {
        if (header.StartsWith("SQPG"u8))
            return true;

        if (header.Length < SnapshotCodec.FileHeaderSize + SnapshotCodec.FileFooterSize)
            throw new InvalidDataException("Binary snapshot file is truncated.");

        SnapshotCodec.ValidateFileHeader(header);
        return false;
    }

    [System.Runtime.InteropServices.StructLayout(System.Runtime.InteropServices.LayoutKind.Sequential)]
    internal readonly record struct Partition(int Index, int Count, uint Checksum, long EarliestExpiry);
}
