using System;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Snapshot.Binary;

/// <summary>One sorted run. Only final partitions need a durable rename.</summary>
internal static class SnapshotRun
{
    internal static IEnumerable<SnapshotRow> Read(string path, SnapshotGeneration.Partition expected, CancellationToken token)
    {
        using var file = File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete, FileOptions.SequentialScan);
        using var window = new SnapshotFileWindow(file, 65536, 0);
        var size = RandomAccess.GetLength(file);
        var crc = Crc32C.InitialValue;
        SnapshotRow? previous = null;
        for (var i = 0; i < expected.Count; i++)
        {
            token.ThrowIfCancellationRequested();
            if (!window.TryRead(4, out var header))
                throw new EndOfStreamException();

            crc = Crc32C.Append(crc, header);
            var length = BinaryPrimitives.ReadInt32LittleEndian(header);
            window.Advance(4);
            if (length is < 4 or > SnapshotCodec.MaxRecordBodyLength || length > size - window.Position)
                throw new InvalidDataException("Invalid partition row size.");

            var body = window.ReadOwned(length);
            crc = Crc32C.Append(crc, body);
            var row = new SnapshotRow(body);
            if (previous?.CompareTo(row) >= 0)
                throw new InvalidDataException("Unsorted snapshot partition.");

            previous = row;
            yield return row;
        }

        if (window.Position != size || Crc32C.Finalize(crc) != expected.Checksum)
            throw new InvalidDataException("Snapshot partition checksum mismatch.");
    }

    internal static SnapshotGeneration.Partition Write(
        string path, IEnumerable<SnapshotRow> rows, int index, long expiryCut, CancellationToken token, Action<string, bool>? observeSync = null)
    {
        var count = 0;
        var crc = Crc32C.InitialValue;
        var earliest = long.MaxValue;
        Span<byte> header = stackalloc byte[4];
        using var file = FileEx.OpenPrivate(path, FileMode.Create, FileAccess.Write);
        using var writer = new Output(file);
        foreach (var row in rows)
        {
            token.ThrowIfCancellationRequested();
            if (index != 0)
            {
                if (row.Deleted)
                    continue;

                var expiry = row.Expiry();
                if (expiry <= expiryCut)
                    continue;

                earliest = Math.Min(earliest, expiry);
            }

            BinaryPrimitives.WriteInt32LittleEndian(header, row.Length);
            writer.Append(header);
            writer.Append(row.Head);
            crc = Crc32C.Append(Crc32C.Append(crc, header), row.Head);
            if (row.Source is { } source)
                crc = writer.AppendEntry(source, crc, token);

            count = checked(count + 1);
        }

        writer.Flush();
        if (index != 0 && count != 0)
        {
            observeSync?.Invoke(path, false);
            SnapshotDurability.Flush(file);
            observeSync?.Invoke(path, true);
        }

        return new SnapshotGeneration.Partition(index, count, Crc32C.Finalize(crc), earliest);
    }

    internal static IEnumerable<SnapshotRow> Merge(IEnumerable<SnapshotRow> older, IEnumerable<SnapshotRow> newer)
    {
        using var left = older.GetEnumerator();
        var more = left.MoveNext();
        foreach (var row in newer)
        {
            while (more && left.Current.CompareTo(row) < 0)
            {
                yield return left.Current;
                more = left.MoveNext();
            }

            if (more && left.Current.CompareTo(row) == 0)
                more = left.MoveNext();

            yield return row;
        }

        while (more)
        {
            yield return left.Current;
            more = left.MoveNext();
        }
    }

    private sealed class Output : IDisposable
    {
        private readonly byte[] _buffer = PayloadBuffer.Rent(65536);
        private readonly SafeFileHandle _file;
        private int _used;
        private long _offset;

        internal Output(SafeFileHandle file)
        {
            _file = file;
        }

        public void Dispose() => PayloadBuffer.Release(_buffer);

        internal void Append(ReadOnlySpan<byte> bytes)
        {
            if (bytes.Length > _buffer.Length - _used)
                Flush();

            if (bytes.Length > _buffer.Length)
            {
                RandomAccess.Write(_file, bytes, _offset);
                _offset += bytes.Length;
                return;
            }

            bytes.CopyTo(_buffer.AsSpan(_used));
            _used += bytes.Length;
        }

        internal uint AppendEntry(WalEntryReader source, uint crc, CancellationToken token)
        {
            for (var chunk = source.Read(); !chunk.IsEmpty; chunk = source.Read())
            {
                token.ThrowIfCancellationRequested();
                Append(chunk);
                crc = Crc32C.Append(crc, chunk);
            }

            return crc;
        }

        internal void Flush()
        {
            if (_used == 0)
                return;

            RandomAccess.Write(_file, _buffer.AsSpan(0, _used), _offset);
            _offset += _used;
            _used = 0;
        }
    }
}
