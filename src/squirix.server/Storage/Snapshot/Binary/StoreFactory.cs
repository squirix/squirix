using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Snapshot.Binary;

internal static class StoreFactory
{
    internal static void ImportBaseline(string path, Action<SnapshotRow> accept, CancellationToken token)
    {
        var reader = new SnapshotReader(SnapshotReader.DefaultWindowSize);
        _ = reader.Load<StoredValue>(path, null, token, accept);
    }

    internal static ISnapshotReader CreateReader() => new SnapshotReader(SnapshotReader.DefaultWindowSize);

    internal static ISnapshotReader CreateReader(int windowSize) => new SnapshotReader(windowSize);

    internal static ISnapshotWriter CreateWriter(PersistenceOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        return new SnapshotWriter(options.DataDir, new FileOperations());
    }

    [Immutable]
    private sealed class SnapshotReader : ISnapshotReader
    {
        internal const int DefaultWindowSize = 512 * 1024;

        private readonly int _windowSize;

        internal SnapshotReader(int windowSize)
        {
            _windowSize = windowSize;
        }

        public ValueTask<LoadResult<T>> LoadStrictAsync<T>(string path, DateTime? expiredAsOf, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return new ValueTask<LoadResult<T>>(Load<T>(path, expiredAsOf, cancellationToken));
        }

        internal LoadResult<T> Load<T>(string path, DateTime? expiredAsOf, CancellationToken cancellationToken, Action<SnapshotRow>? accept = null)
        {
            var records = new LoadedRecords<T>(expiredAsOf, accept);
            if (accept == null && SnapshotGeneration.Read(path) is { } generation)
            {
                for (var i = 0; i < SnapshotGeneration.Width; i++)
                {
                    if (generation.Parts[i].Count == 0)
                        continue;

                    foreach (var row in SnapshotMerge.ReadPartition(generation, i, cancellationToken))
                        records.AddPartitionEntry(row.Body);
                }

                return new LoadResult<T>(records.Entries, records.IdempotencyRecords, records.Lengths);
            }

            using var handle = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete, FileOptions.SequentialScan);
            var fileLength = RandomAccess.GetLength(handle);
            if (fileLength < SnapshotCodec.FileHeaderSize + SnapshotCodec.FileFooterSize)
                throw new InvalidDataException("Binary snapshot file is truncated.");

            var footerOffset = fileLength - SnapshotCodec.FileFooterSize;
            using var window = new SnapshotFileWindow(handle, _windowSize, 0);
            if (!window.TryRead(SnapshotCodec.FileHeaderSize, out var header))
                throw new EndOfStreamException("Binary snapshot file header is truncated.");

            SnapshotCodec.ValidateFileHeader(header);
            window.Advance(SnapshotCodec.FileHeaderSize);
            var crc = Crc32C.Append(Crc32C.InitialValue, SnapshotCodec.Version);
            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (window.Position >= footerOffset)
                    break;

                crc = ReadRecord(window, footerOffset, crc, records);
            }

            ValidateFooter(window, footerOffset, crc);
            return new LoadResult<T>(records.Entries, records.IdempotencyRecords, records.Lengths);
        }

        private static uint ReadRecord<T>(SnapshotFileWindow window, long footerOffset, uint crc, LoadedRecords<T> records)
        {
            if (!window.TryRead(ReadRecordLength(window, footerOffset), out var recordBytes))
                throw new EndOfStreamException("Binary snapshot record body is truncated.");

            if (!SnapshotCodec.TryReadRecord(recordBytes, out var kind, out var body))
                throw new InvalidDataException("Binary snapshot record is truncated.");

            crc = Crc32C.Append(crc, recordBytes);
            switch (kind)
            {
                case RecordKind.Entry:
                    records.AddEntry(body);
                    break;

                case RecordKind.Idempotency:
                    records.AddReceipt(body);
                    break;

                default:
                    throw new InvalidDataException($"Unsupported binary snapshot record kind: {kind}.");
            }

            window.Advance(recordBytes.Length);
            return crc;
        }

        private static int ReadRecordLength(SnapshotFileWindow window, long footerOffset)
        {
            if (!window.TryRead(SnapshotCodec.RecordHeaderSize, out var recordHeader))
                throw new EndOfStreamException("Binary snapshot record header is truncated.");

            var bodyLength = BinaryPrimitives.ReadUInt32LittleEndian(recordHeader[1..]);
            if (bodyLength > SnapshotCodec.MaxRecordBodyLength)
                throw new InvalidDataException("Binary snapshot record body exceeds the maximum allowed length.");

            var recordLength = SnapshotCodec.ComputeRecordLength(int.CreateChecked(bodyLength));
            return recordLength <= footerOffset - window.Position ? recordLength : throw new InvalidDataException("Binary snapshot record extends past the file footer.");
        }

        private static void ValidateFooter(SnapshotFileWindow window, long footerOffset, uint crc)
        {
            if (window.Position != footerOffset)
                throw new InvalidDataException("Binary snapshot file footer is misaligned.");

            if (!window.TryRead(SnapshotCodec.FileFooterSize, out var footer))
                throw new EndOfStreamException("Binary snapshot file footer is truncated.");

            SnapshotCodec.ValidateFileFooter(footer, Crc32C.Finalize(crc));
        }

        /// <summary>The records a load has read so far.</summary>
        /// <typeparam name="T">The entry value type.</typeparam>
        [Mutable]
        private sealed class LoadedRecords<T>
        {
            private readonly Action<SnapshotRow>? _accept;
            private readonly DateTime? _expiredAsOf;

            internal LoadedRecords(DateTime? expiredAsOf, Action<SnapshotRow>? accept)
            {
                _expiredAsOf = expiredAsOf;
                _accept = accept;
            }

            internal List<(CacheKey Key, NodeCacheEntry<T> Entry)> Entries { get; } = [];

            internal List<PersistedIdempotencyRecord> IdempotencyRecords { get; } = [with(16)];

            internal List<int?> Lengths { get; } = [];

            internal void AddPartitionEntry(byte[] body) => AddEntry(body, PayloadBuffer.IsPooled(body.Length) ? null : body);

            internal void AddReceipt(ReadOnlySpan<byte> body)
            {
                if (_accept != null)
                    throw new InvalidDataException("Local snapshot contains unmapped receipts.");

                IdempotencyRecords.Add(IdempotencyCodec.Read(body));
            }

            /// <summary>Adds an entry record, skipping it when it expired by the load cutoff.</summary>
            /// <param name="body">The entry record body.</param>
            /// <param name="ownedFrame">A dedicated partition row that can outlive the reader.</param>
            /// <exception cref="InvalidDataException">The body is not a readable entry.</exception>
            internal void AddEntry(ReadOnlySpan<byte> body, byte[]? ownedFrame = null)
            {
                if (!SnapshotCodec.TryReadEntryBody<T>(body, out var key, out var entry, out var encodedLength, _expiredAsOf, ownedFrame))
                    throw new InvalidDataException("Binary snapshot entry body could not be read.");

                if (entry == null)
                    return;

                if (_accept != null)
                {
                    var copy = GC.AllocateUninitializedArray<byte>(body.Length);
                    body.CopyTo(copy);
                    _accept(new SnapshotRow(copy));
                    return;
                }

                Entries.Add((key, entry));
                Lengths.Add(encodedLength);
            }
        }
    }
}
