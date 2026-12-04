using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Immutable;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Replication;

/// <summary>Persists the dynamic catalog slot checkpoint in its own format.</summary>
/// <remarks>The caller holds the exclusive data-directory lock and serializes writes in catalog apply order.</remarks>
[Immutable]
internal sealed class CatalogCheckpointStore
{
    internal const string FirstName = "cluster-catalog-checkpoint.0";
    internal const string SecondName = "cluster-catalog-checkpoint.1";
    internal const string TempName = "cluster-catalog-checkpoint" + FileExtensions.Temp;

    private const int HeaderSize = sizeof(uint) + sizeof(ushort) + 16 + sizeof(ulong) + sizeof(int);
    private const int RangeSize = sizeof(int) + sizeof(int) + 16 + sizeof(ulong);
    private const int ChecksumSize = sizeof(uint);
    private const int MaximumLength = HeaderSize + (RedisHashSlot.Count * RangeSize) + ChecksumSize;
    private const uint Magic = 0x43435153U;
    private const ushort Version = 1;

    private readonly string _firstPath;
    private readonly string _secondPath;
    private readonly string _tempPath;

    internal CatalogCheckpointStore(string dataDirectory)
    {
        var directory = FilePathValidator.ResolveValidatedDirectoryPath(dataDirectory);
        _firstPath = PathEx.Combine(directory, FirstName);
        _secondPath = PathEx.Combine(directory, SecondName);
        _tempPath = PathEx.Combine(directory, TempName);
    }

    internal async Task<CatalogCheckpoint?> ReadAsync(CancellationToken cancellationToken)
    {
        var (checkpoint, _) = await ReadLatestAsync(cancellationToken).ConfigureAwait(false);
        return checkpoint;
    }

    internal async Task WriteAsync(CatalogCheckpoint checkpoint, CancellationToken cancellationToken)
    {
        if (checkpoint.ClusterId == Guid.Empty)
            throw new InvalidDataException("Catalog checkpoint must identify its cluster.");

        var (previous, latestPath) = await ReadLatestAsync(cancellationToken).ConfigureAwait(false);
        if (previous != null)
        {
            if (previous.ClusterId != checkpoint.ClusterId)
                throw new InvalidDataException("Catalog checkpoint belongs to a different cluster.");
            previous.Slots.ValidateSuccessor(checkpoint.Slots);
        }

        var length = HeaderSize + (checkpoint.Slots.Ranges.Length * RangeSize) + ChecksumSize;
        var bytes = ArrayPool<byte>.Shared.Rent(length);
        try
        {
            Encode(checkpoint, bytes.AsSpan(0, length));
            using (var handle = FileEx.OpenPrivate(_tempPath, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                await RandomAccess.WriteAsync(handle, bytes.AsMemory(0, length), 0, cancellationToken).ConfigureAwait(false);
                RandomAccess.FlushToDisk(handle);
            }

            cancellationToken.ThrowIfCancellationRequested();

            // Keep the newest checkpoint intact while reusing its older sibling.
            var destination = string.Equals(latestPath, _firstPath, StringComparison.Ordinal) ? _secondPath : _firstPath;
            File.Delete(destination);
            _ = FileEx.PublishFile(_tempPath, destination, TimeProvider.System);
        }
        finally
        {
            ArrayPool<byte>.Shared.ReturnCleared(bytes);
            _ = FileEx.TryDeleteFile(_tempPath);
        }
    }

    private static async Task<CatalogCheckpoint?> ReadFileAsync(string path, CancellationToken cancellationToken)
    {
        try
        {
            using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete, FileOptions.SequentialScan);
            var length = RandomAccess.GetLength(handle);
            if (length is < HeaderSize + RangeSize + ChecksumSize or > MaximumLength)
                throw new InvalidDataException("Catalog checkpoint length is invalid.");

            var size = int.CreateChecked(length);
            var bytes = ArrayPool<byte>.Shared.Rent(size);
            try
            {
                var read = await HandleEx.ReadExactAsync(handle, bytes.AsMemory(0, size), 0, cancellationToken).ConfigureAwait(false);
                return read != null
                    ? Decode(bytes.AsSpan(0, size))
                    : throw new InvalidDataException("Catalog checkpoint was truncated.");
            }
            finally
            {
                ArrayPool<byte>.Shared.ReturnCleared(bytes);
            }
        }
        catch (Exception exception) when (exception is FileNotFoundException or DirectoryNotFoundException)
        {
            return null;
        }
    }

    private static void Encode(CatalogCheckpoint checkpoint, Span<byte> bytes)
    {
        BinaryPrimitives.WriteUInt32LittleEndian(bytes, Magic);
        BinaryPrimitives.WriteUInt16LittleEndian(bytes[4..], Version);
        _ = checkpoint.ClusterId.TryWriteBytes(bytes[6..], true, out _);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[22..], checkpoint.Slots.Revision);
        BinaryPrimitives.WriteInt32LittleEndian(bytes[30..], checkpoint.Slots.Ranges.Length);

        var offset = HeaderSize;
        foreach (var range in checkpoint.Slots.Ranges)
        {
            BinaryPrimitives.WriteInt32LittleEndian(bytes[offset..], range.Start);
            BinaryPrimitives.WriteInt32LittleEndian(bytes[(offset + 4)..], range.End);
            _ = range.GroupId.TryWriteBytes(bytes[(offset + 8)..], true, out _);
            BinaryPrimitives.WriteUInt64LittleEndian(bytes[(offset + 24)..], range.Epoch);
            offset += RangeSize;
        }

        BinaryPrimitives.WriteUInt32LittleEndian(bytes[offset..], Crc32C.Compute(bytes[..offset]));
    }

    private static CatalogCheckpoint Decode(ReadOnlySpan<byte> bytes)
    {
        if (BinaryPrimitives.ReadUInt32LittleEndian(bytes) != Magic || BinaryPrimitives.ReadUInt16LittleEndian(bytes[4..]) != Version)
            throw new InvalidDataException("Catalog checkpoint format is invalid or unsupported.");

        var count = BinaryPrimitives.ReadInt32LittleEndian(bytes[30..]);
        if (count is < 1 or > RedisHashSlot.Count || bytes.Length != HeaderSize + (count * RangeSize) + ChecksumSize)
            throw new InvalidDataException("Catalog checkpoint range count does not match the file length.");

        var checksum = BinaryPrimitives.ReadUInt32LittleEndian(bytes[^ChecksumSize..]);
        if (checksum != Crc32C.Compute(bytes[..^ChecksumSize]))
            throw new InvalidDataException("Catalog checkpoint checksum is invalid.");

        var cluster = new Guid(bytes.Slice(6, 16), true);
        if (cluster == Guid.Empty)
            throw new InvalidDataException("Catalog checkpoint must identify its cluster.");

        var revision = BinaryPrimitives.ReadUInt64LittleEndian(bytes[22..]);
        var ranges = ImmutableArray.CreateBuilder<CatalogSlotRange>(count);
        var offset = HeaderSize;
        for (var i = 0; i < count; i++)
        {
            ranges.Add(new CatalogSlotRange(
                BinaryPrimitives.ReadInt32LittleEndian(bytes[offset..]),
                BinaryPrimitives.ReadInt32LittleEndian(bytes[(offset + 4)..]),
                new Guid(bytes.Slice(offset + 8, 16), true),
                BinaryPrimitives.ReadUInt64LittleEndian(bytes[(offset + 24)..])));
            offset += RangeSize;
        }

        return new CatalogCheckpoint(cluster, new CatalogSlotMap(revision, ranges.MoveToImmutable()));
    }

    private async Task<(CatalogCheckpoint? Checkpoint, string? Path)> ReadLatestAsync(CancellationToken cancellationToken)
    {
        var first = await ReadFileAsync(_firstPath, cancellationToken).ConfigureAwait(false);
        var second = await ReadFileAsync(_secondPath, cancellationToken).ConfigureAwait(false);
        if (second == null)
            return (first, first != null ? _firstPath : null);
        if (first == null)
            return (second, _secondPath);

        if (first.ClusterId != second.ClusterId)
            throw new InvalidDataException("Catalog checkpoint slots belong to different clusters.");

        if (first.Slots.Revision > second.Slots.Revision)
        {
            second.Slots.ValidateSuccessor(first.Slots);
            return (first, _firstPath);
        }

        first.Slots.ValidateSuccessor(second.Slots);
        return (second, _secondPath);
    }
}
