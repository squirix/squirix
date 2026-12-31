using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Snapshot.Binary;

[Immutable]
internal sealed class SnapshotWriter : ISnapshotWriter, IIncrementalSnapshotWriter
{
    private readonly string _dataDir;
    private readonly IStorageFileOperations _fileOperations;

    internal SnapshotWriter(string dataDir)
        : this(dataDir, new FileOperations())
    {
    }

    internal SnapshotWriter(string dataDir, IStorageFileOperations fileOperations)
    {
        _dataDir = dataDir;
        _fileOperations = fileOperations;
    }

    internal Action<string, bool>? ObserveSync { get; init; }

    public int AllocateIndex(int publishedIndex)
    {
        var highest = publishedIndex;
        foreach (var path in Directory.GetFiles(_dataDir, $"{FilePrefixes.Snapshot}*{FileExtensions.Snapshot}"))
            highest = Math.Max(highest, SnapshotFileName.ParseIndex(Path.GetFileName(path)));

        // A crash may leave durable partitions without their generation directory.
        foreach (var part in Directory.EnumerateFiles(_dataDir, $"{FilePrefixes.Snapshot}*{FileExtensions.Snapshot}.part*"))
        {
            var name = Path.GetFileName(part);
            if (SnapshotFileName.TryParsePartition(name, out var index, out _))
                highest = Math.Max(highest, index);
        }

        return checked(highest + 1);
    }

    public async ValueTask<string> WriteAsync<T>(
        int index,
        IReadOnlyList<(CacheKey Key, NodeCacheEntry<T> Entry)> items,
        IReadOnlyList<PersistedIdempotencyRecord> idempotencyRecords,
        CancellationToken cancellationToken)
    {
        var tmp = PathEx.Combine(_dataDir, $"{FilePrefixes.Snapshot}{InvariantDigitStrings.FormatD6(index)}{FileExtensions.Temp}");
        var bodyLengths = ArrayPool<int>.Shared.Rent(items.Count + idempotencyRecords.Count);
        byte[]? writeBuffer = null;
        try
        {
            var (totalFileSize, maxRecordLength) = SnapshotFileEncoder.ComputeWriteMetrics(items, idempotencyRecords, bodyLengths);
            writeBuffer = PayloadBuffer.Rent(Math.Max(SnapshotFileEncoder.WriteBatchSize, maxRecordLength));
            await WriteSnapshotTempFileAsync(tmp, items, idempotencyRecords, bodyLengths, writeBuffer, totalFileSize, cancellationToken).ConfigureAwait(false);
            var snap = SnapshotFileName.BuildPath(_dataDir, index);
            return _fileOperations.PublishSnapshot(tmp, snap) ? snap : throw new IOException("Failed to publish snapshot.");
        }
        finally
        {
            ArrayPool<int>.Shared.ReturnCleared(bodyLengths);
            if (writeBuffer != null)
                PayloadBuffer.Release(writeBuffer);

            _ = FileEx.TryDeleteFile(tmp);
        }
    }

    public (string Path, int Count) WriteGeneration(int index, SnapshotRef? basis, int segment, ulong through, DateTime? cutoff, CancellationToken token)
    {
        using var merge = new SnapshotMerge(_dataDir, token) { ObserveSync = ObserveSync };
        var generation = merge.Build(index, basis, segment, through, cutoff);
        var count = 0;
        foreach (var part in generation.Parts)
            count = checked(count + part.Count);

        return (generation.Path, count);
    }

    private static async Task WriteSnapshotTempFileAsync<T>(
        string tmp,
        IReadOnlyList<(CacheKey Key, NodeCacheEntry<T> Entry)> items,
        IReadOnlyList<PersistedIdempotencyRecord> idempotencyRecords,
        int[] bodyLengths,
        byte[] writeBuffer,
        long totalFileSize,
        CancellationToken cancellationToken)
    {
        using var handle = FileEx.OpenPrivate(tmp, FileMode.Create, FileAccess.ReadWrite, FileShare.Read | FileShare.Delete, SnapshotDurability.GetTempFileOptions());
        await SnapshotFileEncoder.WriteFileAsync(handle, items, idempotencyRecords, bodyLengths, writeBuffer, totalFileSize, cancellationToken).ConfigureAwait(false);
        SnapshotDurability.Flush(handle);
    }
}
