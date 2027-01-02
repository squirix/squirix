using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Threading;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Utils;

namespace Squirix.Server.Storage.Replication;

/// <summary>Low-level buffered <see cref="RandomAccess" /> file access for a replica-group log.</summary>
/// <remarks>
/// Methods are synchronous and intended to be invoked from a background durability worker. Writes are buffered and made durable by
/// <see cref="Flush" />, which calls <see cref="RandomAccess.FlushToDisk" /> on every platform; write-through would add a synchronous
/// device write before each flush, and Windows honors it only on SCSI/FC devices. The owning log gate serializes access to the live handle.
/// Background preparation only uses the inactive slot and is drained before any rewrite, reopen, or shutdown can reuse its files.
/// </remarks>
internal sealed class GroupLogDurability : IDisposable
{
    private const string LogNotOpenMessage = "replica group log is not open.";

    /// <summary>Marks <see cref="_knownLength" /> as unknown: the next write must size the file itself.</summary>
    private const long UnknownLength = -1L;

    private readonly HashSet<string> _flushedEntries = [with(StringComparer.Ordinal)];

    private readonly Lock _flushedEntriesGate = new();

    private long _flushCount;

    private SafeFileHandle? _handle;

    /// <summary>The exact length of the live log file when every operation since the handle was installed is known to have succeeded, otherwise <see cref="UnknownLength" />.</summary>
    private long _knownLength = UnknownLength;

    private long _setLengthCount;

    /// <summary>Gets the number of flushes of the live log that <see cref="Flush" /> completed. Written by the durability worker; read cross-thread.</summary>
    internal long FlushCount => Volatile.Read(ref _flushCount);

    internal GroupResourceCounters Resources { get; } = new();

    /// <summary>Gets the number of times <see cref="Write" /> sized the file after writing. Written by the durability worker; read cross-thread.</summary>
    internal long SetLengthCount => Volatile.Read(ref _setLengthCount);

    /// <inheritdoc />
    public void Dispose() => Reset();

    /// <summary>Opens a generation file that is not the live log and empties it, flushing the empty file and its directory entry.</summary>
    /// <param name="path">The generation file path.</param>
    /// <returns>The handle of the emptied file.</returns>
    internal static SafeFileHandle OpenStandby(string path) => OpenStandby(path, true, FileShare.Read, CancellationToken.None);

    /// <summary>Reopens a standby file whose unsealed frames were prepared by this log.</summary>
    /// <param name="path">The standby file path.</param>
    /// <returns>The handle of the prepared file.</returns>
    internal static SafeFileHandle ReopenStandby(string path) => FileEx.OpenPrivate(path, FileMode.Open, FileAccess.ReadWrite);

    /// <summary>Writes the header of <paramref name="generation" /> at the start of a file whose frames are already flushed, then flushes it.</summary>
    /// <param name="handle">The handle of the generation file.</param>
    /// <param name="generation">The generation to seal, at least 1.</param>
    /// <remarks>This write is the commit point of a generation: a file without a valid header is never selected.</remarks>
    internal static void Seal(SafeFileHandle handle, ulong generation)
    {
        Span<byte> header = stackalloc byte[GroupLogSlots.HeaderSize];
        GroupLogSlots.WriteHeader(header, generation);
        RandomAccess.Write(handle, header, 0);
        RandomAccess.FlushToDisk(handle);
    }

    /// <summary>Makes a sealed generation file the live log and empties the file it supersedes.</summary>
    /// <param name="handle">The handle of the sealed file; ownership moves to this instance.</param>
    /// <exception cref="IOException">Thrown when the superseded file cannot be emptied; the new file is already the live log by then.</exception>
    internal void Adopt(SafeFileHandle handle)
    {
        var previous = Swap(handle);
        if (previous == null)
            return;

        try
        {
            RandomAccess.SetLength(previous, 0);
            RandomAccess.FlushToDisk(previous);
        }
        finally
        {
            previous.Dispose();
        }
    }

    /// <summary>Opens (creating if needed) the log file of a generation as its active file and seals it as that generation.</summary>
    /// <param name="path">The generation file path.</param>
    /// <param name="generation">The generation to seal, at least 1.</param>
    /// <remarks>Used when no log exists yet; the file holds only its header afterwards.</remarks>
    internal void Create(string path, ulong generation)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);
        Reset();
        var handle = OpenStandbyOnce(path);
        try
        {
            Seal(handle, generation);
        }
        catch
        {
            handle.Dispose();
            throw;
        }

        _ = Swap(handle);
    }

    /// <summary>Flushes the log to stable storage.</summary>
    /// <exception cref="InvalidOperationException">Thrown when the log handle is not open.</exception>
    internal void Flush()
    {
        var handle = ThrowHelper.Required(_handle, LogNotOpenMessage);
        var start = Stopwatch.GetTimestamp();
        try
        {
            RandomAccess.FlushToDisk(handle);
            Resources.RecordFlush(Stopwatch.GetElapsedTime(start).Ticks);
        }
        catch
        {
            ForgetKnownLength();
            throw;
        }

        _ = Interlocked.Increment(ref _flushCount);
    }

    /// <summary>Opens (creating if needed) the log file and sizes it to <paramref name="length" />.</summary>
    /// <param name="path">The log file path.</param>
    /// <param name="length">The desired log length in bytes.</param>
    internal void Open(string path, long length)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);
        Reset();
        var handle = FileEx.OpenPrivate(path, FileMode.OpenOrCreate, FileAccess.ReadWrite);
        _ = Swap(handle);
        Resize(handle, length, true);
    }

    /// <summary>Opens and empties the standby file for background preparation.</summary>
    /// <param name="path">The standby file path.</param>
    /// <param name="cancellationToken">The token checked before truncating the file.</param>
    /// <returns>The handle of the emptied file.</returns>
    /// <remarks>An exclusive handle keeps a reopened log away from an I/O worker that exceeded its shutdown budget.</remarks>
    internal SafeFileHandle OpenStandbyForPreparation(string path, CancellationToken cancellationToken) => OpenStandbyOnce(path, FileShare.None, cancellationToken);

    /// <summary>Like <see cref="OpenStandby(string)" />, but flushes the directory entry only the first time this instance opens <paramref name="path" />.</summary>
    /// <param name="path">The generation file path.</param>
    /// <returns>The handle of the emptied file.</returns>
    /// <remarks>The generation files are rewritten on every compaction; their entries do not change after the first flush in this process.</remarks>
    internal SafeFileHandle OpenStandbyOnce(string path) => OpenStandbyOnce(path, FileShare.Read, CancellationToken.None);

    /// <summary>Truncates the log to <paramref name="length" /> bytes.</summary>
    /// <param name="length">The new log length in bytes.</param>
    /// <exception cref="InvalidOperationException">Thrown when the log handle is not open.</exception>
    internal void Truncate(long length)
    {
        var handle = ThrowHelper.Required(_handle, LogNotOpenMessage);
        Resize(handle, length, false);
    }

    /// <summary>Writes bytes at <paramref name="fileOffset" /> and sizes the file to exactly <paramref name="fileOffset" /> plus the data length.</summary>
    /// <param name="data">The bytes to write.</param>
    /// <param name="fileOffset">The byte offset at which to write.</param>
    /// <exception cref="InvalidOperationException">Thrown when the log handle is not open.</exception>
    internal void Write(ReadOnlyMemory<byte> data, long fileOffset) => WriteCore(data.Span, null, fileOffset);

    /// <summary>Appends a header, immutable payload and checksum with one file length update.</summary>
    /// <param name="parts">The frame segments in file order.</param>
    /// <param name="fileOffset">The start of the frame.</param>
    internal void WriteFrame(ReadOnlyMemory<byte>[] parts, long fileOffset) => WriteCore(default, parts, fileOffset);

    private static SafeFileHandle OpenStandby(string path, bool flushEntry, FileShare share, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);
        var handle = FileEx.OpenPrivate(path, FileMode.OpenOrCreate, FileAccess.ReadWrite, share);
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            RandomAccess.SetLength(handle, 0);
            RandomAccess.FlushToDisk(handle);
            if (flushEntry)
                FileEx.FlushDirectoryEntry(path);
            return handle;
        }
        catch
        {
            handle.Dispose();
            throw;
        }
    }

    private void ForgetKnownLength() => _knownLength = UnknownLength;

    private SafeFileHandle OpenStandbyOnce(string path, FileShare share, CancellationToken cancellationToken)
    {
        ArgumentException.ThrowIfNullOrEmpty(path);
        bool flushEntry;
        lock (_flushedEntriesGate)
            flushEntry = _flushedEntries.Add(path);

        try
        {
            return OpenStandby(path, flushEntry, share, cancellationToken);
        }
        catch when (flushEntry)
        {
            lock (_flushedEntriesGate)
                _ = _flushedEntries.Remove(path);

            throw;
        }
    }

    private void Reset() => Swap(null)?.Dispose();

    private void Resize(SafeFileHandle handle, long length, bool flush)
    {
        ForgetKnownLength();
        RandomAccess.SetLength(handle, length);
        if (flush)
            RandomAccess.FlushToDisk(handle);

        _knownLength = length;
    }

    /// <summary>Replaces the live handle; the only place that assigns it.</summary>
    /// <param name="next">The new live handle, or <see langword="null" /> when the log is closed.</param>
    /// <returns>The previous live handle, now owned by the caller.</returns>
    private SafeFileHandle? Swap(SafeFileHandle? next)
    {
        var previous = _handle;
        _handle = next;
        ForgetKnownLength();
        return previous;
    }

    [SuppressMessage("Usage", "MA0045", Justification = "The dedicated durability worker must finish the synchronous write before flushing the same handle.")]
    private void WriteCore(ReadOnlySpan<byte> data, ReadOnlyMemory<byte>[]? parts, long fileOffset)
    {
        var handle = ThrowHelper.Required(_handle, LogNotOpenMessage);
        var length = data.Length;
        if (parts != null)
        {
            foreach (var part in parts)
                length = checked(length + part.Length);
        }

        var newEnd = fileOffset + length;
        var appendsAtKnownEnd = _knownLength == fileOffset;

        // Any failure below leaves the file length unknown until a later write sizes it again.
        ForgetKnownLength();
        if (parts == null)
            RandomAccess.Write(handle, data, fileOffset);
        else
            RandomAccess.Write(handle, parts, fileOffset);
        Resources.RecordWrite(length);

        // A failed appending can leave valid frames beyond the in-memory logical end; sizing the file to the
        // intended new end truncates any stale suffix so recovery never accepts it. When the write starts exactly at
        // the known file end, the file holds nothing beyond it, so the write cannot leave a stale suffix and sizing is skipped.
        if (!appendsAtKnownEnd)
        {
            RandomAccess.SetLength(handle, newEnd);
            _ = Interlocked.Increment(ref _setLengthCount);
        }

        _knownLength = newEnd;
    }
}
