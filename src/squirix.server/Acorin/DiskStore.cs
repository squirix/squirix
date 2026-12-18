using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Numerics;
using System.Runtime.ExceptionServices;
using System.Runtime.InteropServices;
using System.Text.Json.Serialization;
using System.Threading;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Logging;
using Squirix.Server.Utils;

namespace Squirix.Server.Acorin;

/// <summary>
/// The on-disk directory points to immutable collision chains.
/// Checkpoints publish a generation by renaming its manifest in the same directory.
/// </summary>
internal sealed class DiskStore : IDisposable
{
    private const int InitialValueBytes = InlineWriteLimit;

    private const long ChunkBytes = 8L << 20;

    private const int HeaderBytes = 40;

    private const int InlineKeyLimit = 512;

    private const int InlineValueLimit = 4096;

    private const int InlineWriteLimit = 1024;

    private const int KeyMismatch = -2;

    private const int MaxHeadGroups = 8192;

    private const int ReopenScratchBytes = 52 * 1024;

    private readonly Action _closeWindow;

    private readonly WriteWindowTuner _tuner;

    private readonly long _hashSeed;

    private readonly SafeFileHandle _ownership;

    private readonly Lazy<RecordCache>? _recordsOwner;

    private readonly LargeValueCache? _largeValueCache;

    private readonly IServerLogger _logger;

    private readonly Lock[] _stripes = CreateStripes();

    private readonly WriteWindow _window;

    private readonly Lock _deferredDeleteGate = new();
    private readonly ScratchState? _scratch;

    private List<string>? _deferredDeletes;
    private DiskDirectory _directory;

    private Generation _generation;

    private Writeback _writeback;

    internal DiskStore(IServerLogger logger, string path, in Options options, LargeValueCache? largeValueCache, ScratchSpace? scratchSpace = null)
    {
        _logger = logger;
        _generation.Stem = Path.GetFullPath(path);
        if (GenerationPublisher.IsReservedStem(_generation.Stem))
            throw new ArgumentException("Acorin backing names cannot use a reserved sidecar suffix.", nameof(path));

        var (buckets, historySlots, reopen, ramHeads, recordCacheBytes, fileCacheReserve, seed) = options;
        _largeValueCache = largeValueCache;
        _hashSeed = seed;
        if (!int.IsPow2(buckets) || buckets < _stripes.Length)
            throw new ArgumentOutOfRangeException(nameof(options));
        if (recordCacheBytes > 0)
            _recordsOwner = new Lazy<RecordCache>(() => new RecordCache(recordCacheBytes));
        if (ramHeads)
        {
            (_directory.CompactDirectory, _directory.Signatures, _directory.Conversion, _directory.DirtyHeadGroups, _directory.HeadGroupShift) =
                HeadTable.CreateDirectory(buckets, reopen);
        }

        if (historySlots > 0 && OperatingSystem.IsLinux() && Environment.Is64BitProcess && Environment.SystemPageSize == 4096)
            Prefetcher = new ReadPrefetcher(8, historySlots);
        _tuner = new WriteWindowTuner(fileCacheReserve);
        _window = new WriteWindow(WriteWindowTuner.MinBytes, ramHeads ? 0 : 8L * buckets);
        _closeWindow = CloseWindow;
        _writeback.NextHint = ChunkBytes;
        DirectorySymlinkGuard.EnsureNoSymlinksInChain(Path.GetDirectoryName(_generation.Stem)!, null);
        _ownership = FileEx.OpenPrivate(_generation.Stem + ".lock", FileMode.OpenOrCreate, FileAccess.ReadWrite, FileShare.None);
        try
        {
            if (!reopen && File.Exists(_generation.Stem + ".generation"))
                throw new IOException("MemoryStore already exists");
            _generation.Path = _generation.CommittedPath = reopen ? GenerationFiles.ReadGeneration(_generation.Stem) : _generation.Stem;
            (_generation.File, _generation.Values) = GenerationFiles.OpenGeneration(_generation.Path, reopen);
            _directory.Mask = buckets - 1;
            _generation.Tail = checked(long.CreateChecked(buckets) * sizeof(long));
            if (reopen)
                GenerationFiles.RestoreGeneration(this, buckets);
            else
                RandomAccess.SetLength(_generation.File, _generation.Tail);

            if (reopen)
                GenerationFiles.ReclaimUnpublishedFiles(this);

            _scratch = ScratchState.Open(this, scratchSpace);
        }
        catch
        {
            Records?.Dispose();
            GenerationFiles.CloseFailedOpen(this, reopen);
            throw;
        }
    }

    internal Action? BeforeHeadPublication { get; set; }

    internal Action? BeforeExtentFlush { get; set; }

    internal Action? BeforeScratchCandidateWrite { get; set; }

    internal ReadPrefetcher? Prefetcher { get; }

    internal long BackingBytes => checked(Volatile.Read(ref _generation.Tail) + Volatile.Read(ref _generation.ValueTail));

    internal int DeferredDeletionCount
    {
        get
        {
            lock (_deferredDeleteGate)
                return _deferredDeletes?.Count ?? 0;
        }
    }

    internal bool HasExtentFailure => _generation.Extents?.HasFailure == true;

    internal bool RetirementBusy => _scratch?.RetirementBusy == true;

    internal long HintErrors => Interlocked.Read(ref _writeback.HintErrors);

    internal long Hints => Interlocked.Read(ref _writeback.Hints);

    internal long IndexSyncNs { get; private set; }

    internal long PressureFences => _window.Waits;

    internal long PressureTicks => _window.WaitTicks;

    internal SectorStatistics SectorStats => new(
        _largeValueCache?.Hits,
        _directory.CompactDirectory?.LongLength * 4 ?? 0,
        _directory.OverflowReads,
        _directory.OverflowWrites,
        _directory.MirroredBytes,
        Records?.Hits,
        Records?.Writes,
        Records?.Stats);

    internal long TombstoneHints => Interlocked.Read(ref _writeback.TombstoneHints);

    internal long ValueSyncNs { get; private set; }

    private SafeFileHandle Handle => _generation.File;

    private RecordCache? Records => _recordsOwner is { IsValueCreated: true } ? _recordsOwner.Value : null;

    private bool ResidentHeads => _directory.CompactDirectory != null;

    public void Dispose()
    {
        if (_ownership.IsClosed)
            return;

        var interrupted = false;
        try
        {
            _scratch?.DrainRetirement(ref interrupted);
        }
        finally
        {
            try
            {
                CloseFiles();
            }
            finally
            {
                _scratch?.Dispose();
                if (interrupted)
                    Thread.CurrentThread.Interrupt();
            }
        }
    }

    internal static long HeadCharge(int buckets) => checked((6L * buckets) + (64 << 10) + (64 * 4096) + 192);

    internal long CaptureHead(ulong hash)
    {
        _generation.Extents?.CheckFailure();
        var bucket = int.CreateTruncating(hash & uint.CreateTruncating(_directory.Mask));
        lock (_stripes[bucket % _stripes.Length])
            return HeadTable.ReadHead(this, bucket);
    }

    internal void CheckpointHeads()
    {
        if (_scratch != null)
            throw new InvalidOperationException("Scratch stores cannot publish recovery points.");

        GenerationFiles.ResolvePublication(this);
        GenerationFiles.RetryRetirements(this);
        if (_directory.HeadsDirty)
        {
            MirrorHeads();
            RandomAccess.FlushToDisk(_generation.File);
        }

        IndexCheckpoint.Save(_generation.Path, _generation.File, _generation.Values, _directory.Mask + 1, _hashSeed);
        GenerationPublisher.SyncParent(_generation.Path);

        // A later ordinary Flush or Compact still needs the latest directory in the index file.
        if (!string.Equals(_generation.Path, _generation.CommittedPath, StringComparison.Ordinal))
        {
            var id = Guid.ParseExact(Path.GetFileName(_generation.Path), "N");
            var manifest = _generation.Stem + ".generation";
            var pendingManifest = manifest + ".pending";
            if (File.Exists(pendingManifest + ".lock") || File.Exists(manifest + ".lock"))
                throw new IOException("Acorin generation sidecar belongs to another store.");

            using (var output = FileEx.OpenPrivate(pendingManifest, FileMode.Create, FileAccess.Write, FileShare.None))
            {
                RandomAccess.Write(output, id.ToByteArray(), 0);
                RandomAccess.FlushToDisk(output);
            }

            try
            {
                GenerationPublisher.Publish(pendingManifest, manifest);
            }
            catch
            {
                _generation.UncertainPublication = true;
                throw;
            }

            var old = _generation.CommittedPath;
            _generation.CommittedPath = _generation.Path;
            GenerationFiles.RetireGeneration(this, old);
        }
    }

    internal CompactionResult Compact(long now, Func<string, FileOptions, SafeFileHandle>? createTemporary = null)
    {
        if (_scratch != null)
            throw new InvalidOperationException("Use scratch compaction for a scratch backing store.");

        var acquired = 0;
        var requested = Stopwatch.GetTimestamp();
        try
        {
            for (; acquired < _stripes.Length; acquired++)
                _stripes[acquired].Enter();
            return GenerationFiles.CompactUnderLocks(this, now, createTemporary, requested);
        }
        finally
        {
            while (acquired > 0)
                _stripes[--acquired].Exit();
        }
    }

    internal CompactionResult CompactScratch(
        (Action Enter, Action Exit) maintenance,
        long now,
        Func<string, FileOptions, SafeFileHandle>? createTemporary,
        bool reconcileChanges,
        Func<bool>? validateCapture = null,
        Func<bool>? tryEnterMaintenance = null) =>
        GenerationFiles.Scratch.Compact(this, (maintenance.Enter, maintenance.Exit, tryEnterMaintenance), now, createTemporary, reconcileChanges, validateCapture);

    internal WritebackStatistics WritebackStats() => new(
        _window.Limit,
        _tuner.SmallObservations,
        _tuner.LargeObservations,
        _tuner.Expansions,
        _tuner.Contractions);

    /// <summary>MemoryStore holds the shared generation lifetime throughout traversal and hot-set epoch validation.</summary>
    /// <param name="hash">Hash of the exact key bytes.</param>
    /// <param name="key">Exact key bytes.</param>
    /// <param name="destination">Destination for the value when it fits.</param>
    /// <param name="now">Timestamp in the same units as the stored expiry.</param>
    /// <param name="expiry">Expiry of the matched record or zero if it has no expiry.</param>
    /// <returns>Value size or -1 if the key is missing or expired.</returns>
    internal int GetUnderResidentStripe(ulong hash, ReadOnlySpan<byte> key, Span<byte> destination, long now, out long expiry)
    {
        _generation.Extents?.CheckFailure();
        return RecordReader.Get(this, hash, key, destination, now, out expiry);
    }

    /// <summary>The caller holds the key's resident stripe. Generation replacement holds all resident stripes.</summary>
    /// <param name="hash">Hash of the key being probed.</param>
    /// <returns>Whether the backing index can rule out the record.</returns>
    internal bool HasNoBackingRecord(ulong hash)
    {
        var bucket = int.CreateTruncating(hash & uint.CreateTruncating(_directory.Mask));
        var masks = _directory.Signatures;
        var rejectsHash = masks != null && (Volatile.Read(ref masks[bucket]) & HeadTable.SignatureBit(hash)) == 0;
        return rejectsHash || (_directory.CompactDirectory != null
            ? Volatile.Read(ref _directory.CompactDirectory[bucket]) == 0
            : Volatile.Read(ref _generation.Tail) == (_directory.Mask + 1L) * sizeof(long));
    }

    /// <summary>Call only while all publishers are excluded. The old commit remains the recovery authority.</summary>
    internal void MirrorHeads()
    {
        if (!ResidentHeads || !_directory.HeadsDirty)
            return;
        var total = (long.CreateTruncating(_directory.Mask) + 1) * sizeof(long);
        if (_directory.DirtyHeadGroups == null)
            HeadTable.MirrorHeadRange(this, 0, total);
        else
            HeadTable.MirrorDirtyGroups(this, _directory.DirtyHeadGroups, total);

        _directory.HeadsDirty = false;
    }

    internal int ReadCaptured(ReadOnlySpan<byte> key, Span<byte> output, long now, ulong hash, long head, out long expiry) =>
        RecordReader.ReadChain(this, new Lookup(key, output, now, hash, false), head, out expiry);

    internal bool TryReadCapturedPrefix(ReadOnlySpan<byte> key, Span<byte> prefix, ulong hash, long head) =>
        RecordReader.ReadChain(this, new Lookup(key, prefix, 0, hash, true), head, out _) >= prefix.Length;

    internal void Remove(ulong hash, ReadOnlySpan<byte> key) =>
        RecordWriter.Append(this, hash, key, default, 0, true);

    internal void Set(ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long expiresAt = 0, bool populateReadCache = true)
    {
        var hash = KeyHasher.Compute(key, _hashSeed);
        RecordWriter.Append(this, hash, key, value, expiresAt, false, populateReadCache);
    }

    internal void Set(ulong hash, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long expiresAt, bool populateReadCache = true) =>
        RecordWriter.Append(this, hash, key, value, expiresAt, false, populateReadCache);

    internal void Sync()
    {
        var start = Stopwatch.GetTimestamp();
        var interrupted = false;
        try
        {
            _generation.Extents?.Sync(ref interrupted);
            RandomAccess.FlushToDisk(_generation.Values);
            var next = Stopwatch.GetTimestamp();
            RandomAccess.FlushToDisk(_generation.File);
            ValueSyncNs = long.CreateTruncating(Stopwatch.GetElapsedTime(start, next).TotalNanoseconds);
            IndexSyncNs = long.CreateTruncating(Stopwatch.GetElapsedTime(next).TotalNanoseconds);
            _scratch?.CheckRetirementFailure();
        }
        finally
        {
            if (interrupted)
                Thread.CurrentThread.Interrupt();
        }
    }

    private static Lock[] CreateStripes()
    {
        var locks = new Lock[64];
        for (var i = 0; i < locks.Length; i++)
            locks[i] = new Lock();

        return locks;
    }

    private void CloseFiles()
    {
        var acquired = 0;
        try
        {
            for (; acquired < _stripes.Length; acquired++)
                _stripes[acquired].Enter();
            try
            {
                _generation.Extents?.Close(false);
            }
            finally
            {
                Records?.Dispose();
                _generation.File.Dispose();
                _generation.Values.Dispose();
                _ownership.Dispose();
            }
        }
        finally
        {
            while (acquired > 0)
                _stripes[--acquired].Exit();
        }
    }

    private void CloseWindow()
    {
        if (_writeback.RangeUnavailable || !OperatingSystem.IsLinux() || !Environment.Is64BitProcess)
        {
            Sync();
            return;
        }

        var started = Stopwatch.GetTimestamp();
        var settled = _writeback.PreviousEnd - _writeback.CompleteEnd;
        var end = Volatile.Read(ref _generation.ValueTail);
        try
        {
            if (end > _writeback.PreviousEnd)
                FileWriteback.WriteRange(_generation.Values, _writeback.PreviousEnd, end - _writeback.PreviousEnd, 2);
            if (_writeback.PreviousEnd > _writeback.CompleteEnd)
                FileWriteback.WriteRange(_generation.Values, _writeback.CompleteEnd, _writeback.PreviousEnd - _writeback.CompleteEnd, 7);
            var metaTail = Volatile.Read(ref _generation.Tail);
            _writeback.MetaRecords += _window.Records;
            var dirSize = 8L * (_directory.Mask + 1L);
            var metadataDebt = metaTail - Math.Max(_writeback.MetaEnd, dirSize) + (ResidentHeads ? 0 : Math.Min(dirSize, _writeback.MetaRecords * 4096));
            if (metadataDebt >= 2L * 1024 * 1024)
            {
                var start = ResidentHeads ? Math.Max(_writeback.MetaEnd, dirSize) : 0;
                if (metaTail > start)
                    FileWriteback.WriteRange(Handle, start, metaTail - start, 7);
                _writeback.MetaEnd = metaTail;
                _writeback.MetaRecords = 0;
            }

            _writeback.CompleteEnd = _writeback.PreviousEnd;
            _writeback.PreviousEnd = end;
            _tuner.RecordThroughput(settled, Stopwatch.GetTimestamp() - started);
            _window.Resize(_tuner.Limit);
        }
        catch (Exception ex) when (ex is EntryPointNotFoundException or PlatformNotSupportedException)
        {
            FileWriteback.FallbackToSynchronousWriteback(this);
        }
    }

    [StructLayout(LayoutKind.Auto)]
    private struct DiskDirectory
    {
        internal uint[]? CompactDirectory;

        internal byte[]? Conversion;

        /// <summary>
        /// Only reopened compact directories track changed extents. Writers are stripe-locked.
        /// A byte can be set concurrently to the same value; only exclusive maintenance clears it.
        /// </summary>
        internal byte[]? DirtyHeadGroups;

        internal int HeadGroupShift;

        internal bool HeadsDirty;
        internal int Mask;

        internal long MirroredBytes;

        internal long OverflowReads;

        internal long OverflowWrites;

        internal byte[]? Signatures;
    }

    [StructLayout(LayoutKind.Auto)]
    private struct Generation
    {
        internal string CommittedPath;

        internal long AccountedBytes;
        internal long BaseValueTail;
        internal ExtentLog? Extents;

        internal SafeFileHandle File;

        internal string Path;
        internal string Stem;

        internal long Tail;

        internal bool UncertainPublication;

        internal long ValueTail;

        internal SafeFileHandle Values;
    }

    [StructLayout(LayoutKind.Auto)]
    private readonly ref struct Lookup
    {
        internal Lookup(ReadOnlySpan<byte> key, Span<byte> destination, long now, ulong hash, bool prefixOnly)
        {
            Key = key;
            Destination = destination;
            Now = now;
            Hash = hash;
            PrefixOnly = prefixOnly;
        }

        internal Span<byte> Destination { get; }

        internal ulong Hash { get; }

        internal ReadOnlySpan<byte> Key { get; }

        internal long Now { get; }

        internal bool PrefixOnly { get; }
    }

    [StructLayout(LayoutKind.Auto)]
    private struct Writeback
    {
        internal long CompleteEnd;

        internal long HintErrors;

        internal long Hints;
        internal int HintsUnavailable;

        internal long MetaEnd;

        internal long MetaRecords;

        internal long NextHint;

        internal long PreviousEnd;

        internal bool RangeUnavailable;

        internal long TombstoneHints;

        internal long Tombstones;
    }

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct CompactionResult(long BytesBefore, long BytesAfter, long Examined, long Kept, TimeSpan ExclusivePause, TimeSpan LockWait, bool Published = true);

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct Options(int Buckets, int HistorySlots, bool Reopen, bool RamHeads, int RecordCacheBytes, long FileCacheReserve, long HashSeed);

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct SectorStatistics(
        [property: JsonPropertyName("sharedHits")] long? SharedHits,
        [property: JsonPropertyName("headBytes")] long HeadBytes,
        [property: JsonPropertyName("overflowReads")] long OverflowReads,
        [property: JsonPropertyName("overflowWrites")] long OverflowWrites,
        [property: JsonPropertyName("mirroredBytes")] long MirroredBytes,
        [property: JsonPropertyName("recentHits")] long? RecentHits,
        [property: JsonPropertyName("recentWrites")] long? RecentWrites,
        [property: JsonPropertyName("packedCache")] RecordCache.Statistics? PackedCache);

    [StructLayout(LayoutKind.Auto)]
    internal readonly record struct WritebackStatistics(
        [property: JsonPropertyName("limit")] int Limit,
        [property: JsonPropertyName("small")] long SmallObservations,
        [property: JsonPropertyName("large")] long LargeObservations,
        [property: JsonPropertyName("up")] long Expansions,
        [property: JsonPropertyName("down")] long Contractions);

    internal static class HeadTable
    {
        internal static (uint[] Heads, byte[] Signatures, byte[] Conversion, byte[]? DirtyGroups, int Shift) CreateDirectory(int buckets, bool reopen)
        {
            byte[]? dirtyGroups = null;
            var groupShift = 0;
            var masks = GC.AllocateUninitializedArray<byte>(buckets);
            Array.Fill(masks, reopen ? byte.MaxValue : byte.MinValue);
            if (!reopen)
                return (new uint[buckets], masks, new byte[reopen ? ReopenScratchBytes : 64 << 10], dirtyGroups, groupShift);

            // One flag per 4 KiB extent at ordinary sizes, with capped metadata for larger stores.
            groupShift = Math.Max(9, BitOperations.Log2(uint.CreateTruncating(buckets)) - BitOperations.Log2(MaxHeadGroups));
            var groupCount = int.CreateTruncating((long.CreateTruncating(buckets) + (1L << groupShift) - 1) >> groupShift);
            dirtyGroups = new byte[groupCount];
            return (new uint[buckets], masks, new byte[reopen ? ReopenScratchBytes : 64 << 10], dirtyGroups, groupShift);
        }

        internal static uint EncodeDelta(long address, long basis)
        {
            if (address == 0)
                return 0;
            var delta = address - basis;
            return delta > 0 && ulong.CreateTruncating(delta) < uint.MaxValue ? uint.CreateTruncating(delta) : uint.MaxValue;
        }

        internal static void LoadHeads(DiskStore owner, SafeFileHandle source)
        {
            if (owner._directory.CompactDirectory == null)
                return;

            long directorySize = 8L * owner._directory.CompactDirectory.Length, end = RandomAccess.GetLength(source);
            for (var first = 0; first < owner._directory.CompactDirectory.Length;)
            {
                var count = Math.Min(owner._directory.Conversion!.Length / 8, owner._directory.CompactDirectory.Length - first);
                var bytes = owner._directory.Conversion.AsSpan(0, count * 8);
                RecordReader.ReadExactly(source, bytes, 8L * first);
                var words = MemoryMarshal.Cast<byte, long>(bytes);
                for (var j = 0; j < count; j++)
                {
                    var address = words[j];
                    if (address != 0 && (address < directorySize || address > end - HeaderBytes))
                        throw new InvalidDataException("Checkpoint head outside active generation");
                    owner._directory.CompactDirectory[first + j] = EncodeDelta(address, 0);
                }

                first += count;
            }
        }

        internal static void MirrorDirtyGroups(DiskStore owner, byte[] dirtyGroups, long total)
        {
            var group = 0;
            while (group < dirtyGroups.Length)
            {
                while (group < dirtyGroups.Length && dirtyGroups[group] == 0)
                    group++;
                var first = group;
                while (group < dirtyGroups.Length && dirtyGroups[group] != 0)
                    group++;
                if (first == group)
                    continue;
                var start = (long.CreateTruncating(first) << owner._directory.HeadGroupShift) * sizeof(long);
                var end = Math.Min(total, (long.CreateTruncating(group) << owner._directory.HeadGroupShift) * sizeof(long));
                MirrorHeadRange(owner, start, end);
            }

            // Leave all bits set on failure so a retry covers the complete intended set.
            Array.Clear(dirtyGroups);
        }

        internal static void MirrorHeadRange(DiskStore owner, long offset, long end)
        {
            var directory = owner._directory.CompactDirectory;
            var buffer = owner._directory.Conversion;
            if (directory == null || buffer == null)
                throw new InvalidOperationException("No compact directory is active");
            while (offset < end)
            {
                var count = int.CreateTruncating(Math.Min(end - offset, buffer.Length));
                var bytes = buffer.AsSpan(0, count);
                var words = MemoryMarshal.Cast<byte, long>(bytes);
                var first = int.CreateTruncating(offset / 8);
                var heads = directory.AsSpan(first, words.Length);
                if (heads.Contains(uint.MaxValue))
                    RecordReader.ReadExactly(owner, bytes, offset);
                for (var i = 0; i < heads.Length; i++)
                {
                    if (heads[i] != uint.MaxValue)
                        words[i] = heads[i];
                }

                RandomAccess.Write(owner.Handle, bytes, offset);
                FileWriteback.FlushDirectoryRange(owner, offset, count);
                offset += count;
                owner._directory.MirroredBytes += count;
            }
        }

        internal static void PublishHead(DiskStore owner, int bucket, long address, Action? beforeOverflowWriteback = null)
        {
            if (owner._directory.CompactDirectory != null && EncodeDelta(address, 0) != uint.MaxValue)
            {
                Volatile.Write(ref owner._directory.CompactDirectory[bucket], uint.CreateTruncating(address));
            }
            else
            {
                Span<byte> word = stackalloc byte[8];
                BinaryPrimitives.WriteInt64LittleEndian(word, address);
                var offset = long.CreateTruncating(bucket) * 8;
                if (owner._directory.CompactDirectory != null)
                {
                    // Writeback may fail. Complete it before replacing the file-backed head readers can see.
                    beforeOverflowWriteback?.Invoke();
                    FileWriteback.FlushDirectoryRange(owner, offset, sizeof(long));
                }

                RandomAccess.Write(owner.Handle, word, offset);
                if (owner._directory.CompactDirectory != null)
                {
                    Volatile.Write(ref owner._directory.CompactDirectory[bucket], uint.MaxValue);
                    _ = Interlocked.Increment(ref owner._directory.OverflowWrites);
                }
            }

            if (owner._directory is { DirtyHeadGroups: not null, CompactDirectory: not null })
                owner._directory.DirtyHeadGroups[bucket >> owner._directory.HeadGroupShift] = 1;
            if (owner.ResidentHeads)
                owner._directory.HeadsDirty = true;
        }

        internal static long ReadHead(DiskStore owner, int bucket)
        {
            if (owner._directory.CompactDirectory != null)
            {
                var encoded = owner._directory.CompactDirectory[bucket];
                if (encoded != uint.MaxValue)
                    return encoded;
                _ = Interlocked.Increment(ref owner._directory.OverflowReads);
            }

            Span<byte> word = stackalloc byte[8];
            RecordReader.ReadExactly(owner, word, long.CreateTruncating(bucket) * 8);
            return BinaryPrimitives.ReadInt64LittleEndian(word);
        }

        internal static byte SignatureBit(ulong hash) => byte.CreateTruncating(1 << int.CreateTruncating(hash >> 61));
    }

    private static class FileWriteback
    {
        internal static void FlushDirectoryRange(DiskStore owner, long offset, int length)
        {
            if (owner._scratch != null)
                return;
            if (OperatingSystem.IsLinux() && !owner._writeback.RangeUnavailable)
            {
                try
                {
                    WriteRange(owner.Handle, offset, length, 7);
                    return;
                }
                catch (Exception ex) when (ex is EntryPointNotFoundException or PlatformNotSupportedException)
                {
                    owner._writeback.RangeUnavailable = true;
                }
            }

            RandomAccess.FlushToDisk(owner._generation.File);
        }

        internal static void HintTombstone(DiskStore owner)
        {
            if (!OperatingSystem.IsLinux() || !Environment.Is64BitProcess || Volatile.Read(ref owner._writeback.HintsUnavailable) != 0)
                return;
            if ((Interlocked.Increment(ref owner._writeback.Tombstones) & 4095) != 0)
                return;
            _ = Interlocked.Increment(ref owner._writeback.TombstoneHints);
            int result;
            try
            {
                result = SyncRange(owner.Handle, 0, Volatile.Read(ref owner._generation.Tail), 2);
            }
            catch (EntryPointNotFoundException)
            {
                result = 38;
            }

            if (result == 0)
                return;
            _ = Interlocked.Increment(ref owner._writeback.HintErrors);
            Volatile.Write(ref owner._writeback.HintsUnavailable, 1);
        }

        internal static void HintWriteback(DiskStore owner, long valueEnd)
        {
            if (!OperatingSystem.IsLinux() || !Environment.Is64BitProcess || Volatile.Read(ref owner._writeback.HintsUnavailable) != 0)
                return;
            var mark = Volatile.Read(ref owner._writeback.NextHint);
            if (valueEnd < mark || Interlocked.CompareExchange(ref owner._writeback.NextHint, mark + ChunkBytes, mark) != mark)
                return;
            try
            {
                var data = SyncRange(owner._generation.Values, mark - ChunkBytes, ChunkBytes, 2);
                var metadata = SyncRange(owner.Handle, 0, Math.Max(1, Volatile.Read(ref owner._generation.Tail)), 2);
                _ = Interlocked.Increment(ref owner._writeback.Hints);
                if (data == 0 && metadata == 0)
                    return;
                _ = Interlocked.Increment(ref owner._writeback.HintErrors);

                // Hint-only fallback. The final data and metadata fsyncs are unchanged.
                Volatile.Write(ref owner._writeback.HintsUnavailable, 1);
            }
            catch (EntryPointNotFoundException)
            {
                _ = Interlocked.Increment(ref owner._writeback.HintErrors);
                Volatile.Write(ref owner._writeback.HintsUnavailable, 1);
            }
        }

        internal static void FallbackToSynchronousWriteback(DiskStore owner)
        {
            owner._writeback.RangeUnavailable = true;
            owner.Sync();
            owner._tuner.UseSmallWindow();
            owner._window.Resize(owner._tuner.Limit);
        }

        internal static void WriteRange(SafeFileHandle handle, long start, long length, uint flags)
        {
            if (SyncRange(handle, start, length, flags) == 0)
                return;
            var error = Marshal.GetLastPInvokeError();
            if (error is 22 or 38 or 95)
                throw new PlatformNotSupportedException("Range writeback unavailable");
            throw new IOException($"Window writeback failed with errno {error}", error);
        }

        [DllImport("libc", EntryPoint = "sync_file_range", SetLastError = true)]
        [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
        private static extern int SyncRange(SafeFileHandle file, long offset, long count, uint flags);
    }

    private static class GenerationFiles
    {
        internal static CompactionResult CompactUnderLocks(DiskStore owner, long now, Func<string, FileOptions, SafeFileHandle>? createTemporary, long requested)
        {
            var started = Stopwatch.GetTimestamp();
            ResolvePublication(owner);
            var before = RandomAccess.GetLength(owner._generation.File) + RandomAccess.GetLength(owner._generation.Values);
            RetryRetirements(owner);

            // Keep at most one round of obsolete data while another process prevents cleanup.
            if (owner.DeferredDeletionCount != 0)
                return new CompactionResult(before, before, 0, 0, Stopwatch.GetElapsedTime(started), Stopwatch.GetElapsedTime(requested, started), false);

            var temp = Path.Join(CompactionDirectory(owner._generation.Stem), Guid.NewGuid().ToString("N"));
            SafeFileHandle? candidate = null;
            SafeFileHandle? nextValues = null;
            var replacingDirectory = false;
            try
            {
                candidate = CreateCompactionIndex(temp, createTemporary);
                nextValues = CreateFile(temp + ".values", FileOptions.RandomAccess);
                owner.MirrorHeads();
                var nextSignatures = owner._directory.Signatures == null ? null : new byte[owner._directory.Mask + 1];
                var (end, examined, kept) = new CompactionCopy(owner, candidate, nextValues, now, nextSignatures).Copy();
                RandomAccess.FlushToDisk(nextValues);
                RandomAccess.FlushToDisk(candidate);
                var nextValueTail = RandomAccess.GetLength(nextValues);
                var nextValueHint = checked(((nextValueTail / ChunkBytes) + 1) * ChunkBytes);
                replacingDirectory = true;
                LoadCompactedDirectory(owner, candidate);

                var old = owner._generation;
                owner._generation.File = candidate;
                owner._generation.Values = nextValues;
                owner._generation.Path = temp;
                owner._directory.Signatures = nextSignatures;
                candidate = null;
                nextValues = null;
                FinishCompaction(owner, old, end, nextValueTail, nextValueHint);
                return new CompactionResult(
                    before,
                    owner._generation.Tail + owner._generation.ValueTail,
                    examined,
                    kept,
                    Stopwatch.GetElapsedTime(started),
                    Stopwatch.GetElapsedTime(requested, started));
            }
            catch (Exception error)
            {
                ReleaseCompactionFiles(owner, temp, candidate, nextValues);
                if (!replacingDirectory && error is IOException io && ScratchCapacityException.IsSpaceExhausted(io))
                    throw new ScratchCapacityException(io);
                throw;
            }
        }

        internal static void CloseFailedOpen(DiskStore owner, bool reopen)
        {
            owner._generation.Values?.Dispose();
            owner._generation.File?.Dispose();
            if (!reopen && owner._generation.Values != null)
            {
                DeleteOrDefer(owner, owner._generation.Path + ".values");
                DeleteOrDefer(owner, owner._generation.Path);
            }

            owner._ownership.Dispose();
        }

        internal static void RetireGeneration(DiskStore owner, string generation)
        {
            DeleteOrDefer(owner, generation);
            DeleteOrDefer(owner, generation + ".values");
            DeleteOrDefer(owner, generation + ".commit");
        }

        internal static void RetryRetirements(DiskStore owner)
        {
            lock (owner._deferredDeleteGate)
            {
                if (owner._deferredDeletes is not { } pending)
                    return;
                for (var index = pending.Count - 1; index >= 0; index--)
                {
                    if (TryDelete(pending[index]))
                        pending.RemoveAt(index);
                }

                if (pending.Count == 0 && owner._scratch is { } scratch)
                    scratch.ReleaseDeferred();
            }
        }

        internal static (SafeFileHandle Index, SafeFileHandle Values) OpenGeneration(string name, bool reopen)
        {
            var mode = reopen ? FileMode.Open : FileMode.CreateNew;
            var index = FileEx.OpenPrivate(name, mode, FileAccess.ReadWrite, FileShare.Delete, FileOptions.RandomAccess);
            try
            {
                var valueFile = FileEx.OpenPrivate(name + ".values", mode, FileAccess.ReadWrite, FileShare.Delete, FileOptions.RandomAccess);
                return (index, valueFile);
            }
            catch
            {
                index.Dispose();
                if (!reopen)
                    _ = TryDelete(name);
                throw;
            }
        }

        internal static string ReadGeneration(string stem)
        {
            var manifest = stem + ".generation";
            if (!File.Exists(manifest))
                return stem;
            using var input = File.OpenHandle(manifest);
            Span<byte> bytes = stackalloc byte[16];
            if (RandomAccess.GetLength(input) != bytes.Length)
                throw new InvalidDataException("Invalid generation identifier");
            RecordReader.ReadExactly(input, bytes, 0);
            var directory = CompactionDirectory(stem);
            DirectorySymlinkGuard.EnsureRegularDirectory(directory, false, true);
            return Path.Join(directory, new Guid(bytes).ToString("N"));
        }

        internal static void ReclaimUnpublishedFiles(DiskStore owner)
        {
            // Establish which name survived before deleting files on either side of a prior rename.
            var obsolete = new List<string>();
            FindAbandonedCompactions(owner, obsolete);
            if (!string.Equals(owner._generation.CommittedPath, owner._generation.Stem, StringComparison.Ordinal))
            {
                RemoveIfExists(owner._generation.Stem);
                RemoveIfExists(owner._generation.Stem + ".values");
                RemoveIfExists(owner._generation.Stem + ".commit");
            }

            RemoveIfExists(owner._generation.Stem + ".commit.pending");
            RemoveIfExists(owner._generation.Stem + ".generation.pending");
            foreach (var stale in CollectionsMarshal.AsSpan(obsolete))
                DeleteOrDefer(owner, stale);
            return;

            void RemoveIfExists(string name)
            {
                if (File.Exists(name) && !File.Exists(name + ".lock"))
                    obsolete.Add(name);
            }
        }

        internal static void ResolvePublication(DiskStore owner)
        {
            if (!owner._generation.UncertainPublication)
                return;
            var visible = ReadGeneration(owner._generation.Stem);
            GenerationPublisher.SyncParent(owner._generation.Stem);
            var previous = owner._generation.CommittedPath;
            owner._generation.CommittedPath = visible;
            owner._generation.UncertainPublication = false;
            if (!string.Equals(previous, owner._generation.CommittedPath, StringComparison.Ordinal) && !string.Equals(previous, owner._generation.Path, StringComparison.Ordinal))
                RetireGeneration(owner, previous);
        }

        internal static void RestoreGeneration(DiskStore owner, int buckets)
        {
            IndexCheckpoint.Restore(owner._generation.Path, owner._generation.File, owner._generation.Values, buckets, owner._hashSeed);
            var restoredLength = RandomAccess.GetLength(owner._generation.File);
            if (restoredLength < owner._generation.Tail)
                throw new InvalidDataException("Incomplete directory");
            owner._generation.Tail = restoredLength;
            owner._generation.ValueTail = RandomAccess.GetLength(owner._generation.Values);
            owner._writeback.PreviousEnd = owner._writeback.CompleteEnd = owner._generation.ValueTail;
            owner._writeback.MetaEnd = owner._generation.Tail;
            owner._writeback.NextHint = checked(((owner._generation.ValueTail / ChunkBytes) + 1) * ChunkBytes);
            HeadTable.LoadHeads(owner, owner._generation.File);
        }

        private static SafeFileHandle CreateFile(string name, FileOptions options) => FileEx.OpenPrivate(name, FileMode.CreateNew, FileAccess.ReadWrite, FileShare.Delete, options);

        private static void FinishCompaction(DiskStore owner, Generation old, long end, long valueTail, long nextValueHint)
        {
            ResetWriteback(owner, end, valueTail, nextValueHint);
            CloseCompactedGeneration(owner, old);
        }

        private static void ResetWriteback(DiskStore owner, long end, long valueTail, long nextValueHint)
        {
            owner.Prefetcher?.Reset();
            owner.Records?.Reset();
            owner._generation.ValueTail = valueTail;
            owner._writeback.PreviousEnd = owner._writeback.CompleteEnd = owner._writeback.MetaEnd = owner._writeback.MetaRecords = 0;
            owner._writeback.NextHint = nextValueHint;
            owner._generation.Tail = end;
        }

        private static void CloseCompactedGeneration(DiskStore owner, Generation old)
        {
            old.File.Dispose();
            old.Values.Dispose();
            if (!string.Equals(old.Path, owner._generation.CommittedPath, StringComparison.Ordinal))
                RetireGeneration(owner, old.Path);
        }

        private static SafeFileHandle CreateCompactionIndex(string path, Func<string, FileOptions, SafeFileHandle>? createTemporary)
        {
            _ = DirectoryEx.CreateDirectory(Path.GetDirectoryName(path)!);
            return (createTemporary ?? CreateFile)(path, FileOptions.RandomAccess);
        }

        private static string CompactionDirectory(string stem) => stem + ".compactions";

        private static void FindAbandonedCompactions(DiskStore owner, List<string> obsolete)
        {
            var directory = CompactionDirectory(owner._generation.Stem);
            if (!Directory.Exists(directory))
                return;
            DirectorySymlinkGuard.EnsureRegularDirectory(directory, false, true);

            foreach (var entry in Directory.EnumerateFiles(directory))
            {
                var name = Path.GetFileName(entry).AsSpan();
                if (name.Length < 32 || !Guid.TryParseExact(name[..32], "N", out _))
                    continue;
                var suffix = name[32..];
                if (!suffix.IsEmpty && suffix is not (".values" or ".commit" or ".commit.pending"))
                    continue;

                var stem = entry[..(entry.Length - suffix.Length)];
                if (File.Exists(stem + ".lock") ||
                    (string.Equals(stem, owner._generation.CommittedPath, StringComparison.Ordinal) && suffix is not ".commit.pending"))
                    continue;
                obsolete.Add(entry);
            }
        }

        private static void LoadCompactedDirectory(DiskStore owner, SafeFileHandle candidate)
        {
            try
            {
                HeadTable.LoadHeads(owner, candidate);
            }
            catch
            {
                // The old on-disk directory was mirrored before the copy.
                owner._directory.CompactDirectory = null;
                owner._directory.HeadsDirty = false;
                owner._window.UseDiskDirectory((owner._directory.Mask + 1L) * sizeof(long));
                throw;
            }
        }

        private static void ReleaseCompactionFiles(DiskStore owner, string temp, SafeFileHandle? candidate, SafeFileHandle? nextValues)
        {
            nextValues?.Dispose();
            candidate?.Dispose();
            if (nextValues != null)
                DeleteOrDefer(owner, temp + ".values");
            if (candidate != null)
                DeleteOrDefer(owner, temp);
        }

        private static void DeleteOrDefer(DiskStore owner, string path)
        {
            if (TryDelete(path))
                return;
            lock (owner._deferredDeleteGate)
            {
                var pending = owner._deferredDeletes ??= [];
                if (pending.Contains(path))
                    return;
                pending.Add(path);
            }

            EngineLog.BackingFileDeletionDeferred(owner._logger, path);
        }

        private static bool TryDelete(string path)
        {
            try
            {
                File.Delete(path);
                return true;
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
                return false;
            }
        }

        internal static class Scratch
        {
            internal static CompactionResult Compact(
                DiskStore owner,
                (Action Enter, Action Exit, Func<bool>? TryEnter) maintenance,
                long now,
                Func<string, FileOptions, SafeFileHandle>? createTemporary,
                bool reconcileChanges,
                Func<bool>? validateCapture)
            {
                owner._generation.Extents?.CheckFailure();
                if (owner.RetirementBusy)
                    return ScratchSkipped(owner.BackingBytes);

                RetryRetirements(owner);
                if (owner.DeferredDeletionCount != 0)
                    return ScratchSkipped(owner.BackingBytes);

                var (before, capturedHeads) = CaptureScratchHeads(owner, maintenance);
                if (capturedHeads == null)
                    return ScratchSkipped(before);

                var temp = Path.Join(CompactionDirectory(owner._generation.Stem), Guid.NewGuid().ToString("N"));
                SafeFileHandle? index = null;
                SafeFileHandle? values = null;
                CompactionCopy? copy = null;
                var previous = default(Generation);
                try
                {
                    index = CreateCompactionIndex(temp, createTemporary);
                    values = CreateFile(temp + ".values", FileOptions.RandomAccess);
                    var heads = owner.ResidentHeads ? new uint[capturedHeads.Length] : null;
                    var signatures = heads == null ? null : new byte[capturedHeads.Length];
                    copy = new CompactionCopy(owner, index, values, now, signatures);
                    _ = copy.Copy(capturedHeads, heads);
                    copy.FlushLegacyScratchCandidate();

                    var next = new Generation { File = index, Values = values, Path = temp, Stem = owner._generation.Stem, CommittedPath = temp };
                    return Publish(
                        owner,
                        maintenance,
                        copy,
                        (before, reconcileChanges ? capturedHeads : null),
                        (next, heads, signatures),
                        validateCapture,
                        ref previous);
                }
                catch (UnauthorizedAccessException error) when (copy == null)
                {
                    throw new IOException("Acorin could not create the scratch compaction candidate.", error);
                }
                catch (ScratchCapacityException) when (copy is { QuotaDenied: true })
                {
                    return ScratchSkipped(owner.BackingBytes);
                }
                catch (IOException error) when (previous.File == null && ScratchCapacityException.IsSpaceExhausted(error))
                {
                    throw new ScratchCapacityException(error);
                }
                finally
                {
                    if (previous.File != null)
                        Retire(owner, previous);
                    else
                        ReleaseCandidate(owner, temp, index, values, copy?.ReservedBytes ?? 0);
                }
            }

            private static CompactionResult Publish(
                DiskStore owner,
                (Action Enter, Action Exit, Func<bool>? TryEnter) maintenance,
                CompactionCopy copy,
                (long Bytes, long[]? Heads) capture,
                (Generation Generation, uint[]? Heads, byte[]? Signatures) next,
                Func<bool>? validateCapture,
                ref Generation previous)
            {
                var requested = Stopwatch.GetTimestamp();
                if (!TryEnter(maintenance))
                    return ScratchSkipped(owner.BackingBytes);

                var started = Stopwatch.GetTimestamp();
                try
                {
                    if (validateCapture?.Invoke() == false)
                        return ScratchSkipped(capture.Bytes);

                    var before = owner.BackingBytes;
                    if (before != capture.Bytes)
                    {
                        if (capture.Heads == null)
                            return ScratchSkipped(capture.Bytes);

                        copy.RefreshChangedBuckets(capture.Heads, next.Heads);
                    }

                    var (end, valueEnd, examined, kept) = copy.Progress;
                    var after = checked(end + valueEnd);
                    if (before != capture.Bytes && after > before)
                        return ScratchSkipped(before);

                    var nextHint = checked(((valueEnd / ChunkBytes) + 1) * ChunkBytes);
                    owner._generation.Extents?.CheckFailure();
                    next.Generation.Tail = end;
                    next.Generation.ValueTail = valueEnd;
                    next.Generation.BaseValueTail = valueEnd;
                    next.Generation.AccountedBytes = copy.ReservedBytes;
                    if (owner._scratch is { } scratch)
                        next.Generation.Extents = new ExtentLog(next.Generation.Path, valueEnd, scratch.Writer, () => owner.BeforeExtentFlush?.Invoke());

                    previous = owner._generation;
                    owner._generation = next.Generation;
                    owner._directory.CompactDirectory = next.Heads;
                    owner._directory.Signatures = next.Signatures;
                    owner._directory.HeadsDirty = false;
                    ResetWriteback(owner, end, valueEnd, nextHint);
                    return new CompactionResult(
                        before, after, examined, kept, Stopwatch.GetElapsedTime(started), Stopwatch.GetElapsedTime(requested, started));
                }
                finally
                {
                    maintenance.Exit();
                }
            }

            private static void Retire(DiskStore owner, Generation previous)
            {
                if (owner._scratch is not { } scratch)
                {
                    CloseCompactedGeneration(owner, previous);
                    return;
                }

                // The worker drains and closes the obsolete generation without taking any resident locks.
                scratch.QueueRetirement(() =>
                {
                    try
                    {
                        previous.Extents!.Close(true, path => DeleteOrDefer(owner, path));
                    }
                    finally
                    {
                        previous.File.Dispose();
                        previous.Values.Dispose();
                        RetireGeneration(owner, previous.Path);
                        ReleaseScratchReservation(owner, previous.AccountedBytes);
                    }
                });
            }

            private static void ReleaseCandidate(DiskStore owner, string path, SafeFileHandle? index, SafeFileHandle? values, long bytes)
            {
                ReleaseCompactionFiles(owner, path, index, values);
                ReleaseScratchReservation(owner, bytes);
            }

            private static void ReleaseScratchReservation(DiskStore owner, long bytes)
            {
                if (bytes == 0)
                    return;
                lock (owner._deferredDeleteGate)
                    owner._scratch!.ReleaseOrDefer(bytes, owner._deferredDeletes is { Count: > 0 });
            }

            private static (long Bytes, long[]? Heads) CaptureScratchHeads(DiskStore owner, (Action Enter, Action Exit, Func<bool>? TryEnter) maintenance)
            {
                if (!TryEnter(maintenance))
                    return (owner.BackingBytes, null);

                try
                {
                    var heads = new long[owner._directory.Mask + 1];
                    for (var bucket = 0; bucket < heads.Length; bucket++)
                        heads[bucket] = HeadTable.ReadHead(owner, bucket);
                    return (owner.BackingBytes, heads);
                }
                finally
                {
                    maintenance.Exit();
                }
            }

            private static bool TryEnter((Action Enter, Action Exit, Func<bool>? TryEnter) maintenance)
            {
                if (maintenance.TryEnter is { } tryEnter)
                    return tryEnter();
                maintenance.Enter();
                return true;
            }

            private static CompactionResult ScratchSkipped(long before) => new(before, before, 0, 0, default, default, false);
        }
    }

    private static class RecordReader
    {
        internal static int Get(DiskStore owner, ulong hash, ReadOnlySpan<byte> key, Span<byte> destination, long now, out long expiry)
        {
            var bucket = int.CreateTruncating(hash & uint.CreateTruncating(owner._directory.Mask));
            lock (owner._stripes[bucket % owner._stripes.Length])
                return ReadChain(owner, new Lookup(key, destination, now, hash, false), HeadTable.ReadHead(owner, bucket), out expiry);
        }

        internal static bool KeysEqual(DiskStore owner, long first, long second, int keySize, Span<byte> left, Span<byte> right)
        {
            for (var offset = 0; offset < keySize;)
            {
                var length = Math.Min(keySize - offset, left.Length);
                ReadExactly(owner, left[..length], first + HeaderBytes + offset);
                ReadExactly(owner, right[..length], second + HeaderBytes + offset);
                if (!left[..length].SequenceEqual(right[..length]))
                    return false;
                offset += length;
            }

            return true;
        }

        internal static int ReadChain(DiskStore owner, in Lookup query, long position, out long expiry)
        {
            var directorySize = (owner._directory.Mask + 1L) * sizeof(long);
            ValidateChainHead(owner, position, directorySize);

            var keySpace = HeaderBytes + Math.Min(query.Key.Length, InlineKeyLimit);
            var capacity = keySpace + Math.Min(query.Destination.Length, InlineValueLimit);
            var initial = keySpace + Math.Min(query.Destination.Length, InitialValueBytes);
            Span<byte> record = stackalloc byte[query.PrefixOnly ? capacity : Math.Max(136, capacity)];
            var prefix = record[..Math.Min(record.Length, query.PrefixOnly ? initial : Math.Max(136, initial))];
            var header = record[..HeaderBytes];
            Span<byte> scratch = stackalloc byte[256];
            while (position != 0)
            {
                var fetched = owner.Records?.Read(position, prefix) ?? 0;
                if (fetched == 0)
                    fetched = RandomAccess.Read(owner.Handle, prefix, position);

                if (fetched < HeaderBytes)
                    ReadExactly(owner, header[fetched..], position + fetched);
                var previous = BinaryPrimitives.ReadInt64LittleEndian(header);
                if (previous != 0 && (previous < directorySize || previous >= position))
                    throw new InvalidDataException("Invalid link in cold-store chain");

                var valuePosition = BinaryPrimitives.ReadInt64LittleEndian(header[32..]);
                var size = valuePosition == -1
                    ? ReadInline(owner, in query, record, position, fetched, out expiry)
                    : ReadExternal(owner, in query, record, scratch, position, fetched, out expiry);
                if (size != KeyMismatch)
                    return size;
                position = previous;
            }

            expiry = 0;
            return -1;
        }

        internal static void ReadExactly(SafeFileHandle handle, Span<byte> buffer, long position)
        {
            while (!buffer.IsEmpty)
            {
                var read = RandomAccess.Read(handle, buffer, position);
                if (read == 0)
                    throw new EndOfStreamException();
                buffer = buffer[read..];
                position += read;
            }
        }

        internal static void ReadExactly(DiskStore owner, Span<byte> buffer, long position) => ReadExactly(owner.Handle, buffer, position);

        internal static void ReadValueExactly(DiskStore owner, Span<byte> buffer, long position)
        {
            if (buffer.IsEmpty)
                return;
            if (owner._generation.Extents is { } extents)
            {
                var baseTail = owner._generation.BaseValueTail;
                if (position >= baseTail)
                {
                    extents.ReadExactly(position, buffer);
                    return;
                }

                if (buffer.Length > baseTail - position)
                    throw new InvalidDataException("A value crosses the scratch generation base boundary.");
            }

            ReadExactly(owner._generation.Values, buffer, position);
        }

        internal static void ReadHeader(DiskStore owner, long position, Span<byte> header)
        {
            var directorySize = (long.CreateTruncating(owner._directory.Mask) + 1) * sizeof(long);
            if (position < directorySize || position > owner._generation.Tail - HeaderBytes)
                throw new InvalidDataException("Invalid chain offset");
            ReadExactly(owner, header, position);
            var older = BinaryPrimitives.ReadInt64LittleEndian(header);
            var keySize = BinaryPrimitives.ReadInt32LittleEndian(header[24..]);
            var valueSize = BinaryPrimitives.ReadInt32LittleEndian(header[28..]);
            var valuePosition = BinaryPrimitives.ReadInt64LittleEndian(header[32..]);
            var invalidValue = valuePosition == -1
                ? uint.CreateTruncating(keySize) > InlineKeyLimit || uint.CreateTruncating(valueSize) > InlineValueLimit ||
                  valueSize > owner._generation.Tail - position - HeaderBytes - keySize
                : valuePosition < 0 || valuePosition > owner._generation.ValueTail - Math.Max(valueSize, 0);
            if ((older != 0 && (older < directorySize || older >= position)) || keySize < 0 || valueSize < -1 || keySize > owner._generation.Tail - position - HeaderBytes ||
                invalidValue)
                throw new InvalidDataException("Invalid cold-store record");
        }

        private static void ValidateChainHead(DiskStore owner, long position, long directorySize)
        {
            if (position != 0 && (position < directorySize || position > Volatile.Read(ref owner._generation.Tail) - HeaderBytes))
                throw new InvalidDataException("Invalid chain offset");
        }

        private static bool KeyEquals(DiskStore owner, ReadOnlySpan<byte> key, long position, Span<byte> scratch)
        {
            while (!key.IsEmpty)
            {
                var n = Math.Min(key.Length, scratch.Length);
                ReadExactly(owner, scratch[..n], position);
                if (!key[..n].SequenceEqual(scratch[..n]))
                    return false;
                position += n;
                key = key[n..];
            }

            return true;
        }

        private static int ReadExternal(DiskStore owner, in Lookup query, Span<byte> record, Span<byte> scratch, long position, int fetched, out long expiry)
        {
            expiry = 0;
            var keySize = BinaryPrimitives.ReadInt32LittleEndian(record[24..]);
            var knownKeyBytes = Math.Clamp(fetched - HeaderBytes, 0, query.Key.Length);
            if (keySize != query.Key.Length || BinaryPrimitives.ReadUInt64LittleEndian(record[8..]) != query.Hash ||
                !query.Key[..knownKeyBytes].SequenceEqual(record.Slice(HeaderBytes, knownKeyBytes)) || !KeyEquals(
                    owner,
                    query.Key[knownKeyBytes..],
                    position + HeaderBytes + knownKeyBytes,
                    scratch))
                return KeyMismatch;
            expiry = BinaryPrimitives.ReadInt64LittleEndian(record[16..]);
            var size = BinaryPrimitives.ReadInt32LittleEndian(record[28..]);
            if (size < 0 || (expiry != 0 && query.Now >= expiry))
                return -1;
            var valuePosition = BinaryPrimitives.ReadInt64LittleEndian(record[32..]);
            if (query.PrefixOnly)
            {
                if (query.Destination.Length <= size)
                    ReadValueExactly(owner, query.Destination, valuePosition);
                return size;
            }

            if (query.Destination.Length < size)
                return size;
            var value = query.Destination[..size];
            if (owner._largeValueCache?.TryRead(owner._generation.Values, valuePosition, value) == true)
                return size;
            if (size > 0 && (owner._generation.Extents == null || valuePosition < owner._generation.BaseValueTail))
                owner.Prefetcher?.RecordRead(owner._generation.Values, valuePosition);
            ReadValueExactly(owner, value, valuePosition);
            owner._largeValueCache?.Add(owner._generation.Values, valuePosition, query.Hash, value);
            return size;
        }

        private static int ReadInline(DiskStore owner, in Lookup query, Span<byte> record, long position, int fetched, out long expiry)
        {
            expiry = 0;
            var keyLength = BinaryPrimitives.ReadInt32LittleEndian(record[24..]);
            var valueLength = BinaryPrimitives.ReadInt32LittleEndian(record[28..]);
            if (uint.CreateTruncating(keyLength) > InlineKeyLimit || uint.CreateTruncating(valueLength) > InlineValueLimit)
                throw new InvalidDataException("Invalid inline record");
            if (query.Key.Length != keyLength || BinaryPrimitives.ReadUInt64LittleEndian(record[8..]) != query.Hash)
                return KeyMismatch;
            var requested = query.PrefixOnly ? query.Destination.Length : valueLength;
            var copyLength = requested <= valueLength && requested <= query.Destination.Length ? requested : 0;
            var length = HeaderBytes + keyLength + copyLength;
            var known = Math.Max(HeaderBytes, fetched);
            if (known < length)
                ReadExactly(owner, record[known..length], position + known);
            if (!query.Key.SequenceEqual(record.Slice(HeaderBytes, keyLength)))
                return KeyMismatch;
            expiry = BinaryPrimitives.ReadInt64LittleEndian(record[16..]);
            if (expiry != 0 && query.Now >= expiry)
                return -1;
            record.Slice(HeaderBytes + keyLength, copyLength).CopyTo(query.Destination);
            return valueLength;
        }
    }

    private static class RecordWriter
    {
        internal static void Append(DiskStore owner, ulong hash, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, long expiresAt, bool removed, bool populateReadCache = true)
        {
            if (owner._scratch != null)
                AppendScratch(owner, hash, key, value, expiresAt, removed, populateReadCache);
            else
                AppendDurable(owner, hash, key, value, expiresAt, removed, populateReadCache);
        }

        private static void AppendDurable(
            DiskStore owner,
            ulong hash,
            ReadOnlySpan<byte> key,
            ReadOnlySpan<byte> value,
            long expiresAt,
            bool removed,
            bool populateReadCache)
        {
            var bucket = int.CreateTruncating(hash & uint.CreateTruncating(owner._directory.Mask));
            lock (owner._stripes[bucket % owner._stripes.Length])
            {
                var publishing = false;
                var started = false;
                var exclusive = false;
                try
                {
                    exclusive = owner._window.BeginWrite(HeaderBytes + long.CreateTruncating(key.Length) + value.Length, owner._closeWindow);
                    started = true;
                    var inline = !removed && key.Length <= InlineKeyLimit && value.Length <= InlineWriteLimit;
                    Span<byte> header = stackalloc byte[HeaderBytes];
                    BinaryPrimitives.WriteInt64LittleEndian(header, HeadTable.ReadHead(owner, bucket));
                    BinaryPrimitives.WriteUInt64LittleEndian(header[8..], hash);
                    BinaryPrimitives.WriteInt64LittleEndian(header[16..], expiresAt);
                    BinaryPrimitives.WriteInt32LittleEndian(header[24..], key.Length);
                    BinaryPrimitives.WriteInt32LittleEndian(header[28..], removed ? -1 : value.Length);
                    var bytes = HeaderBytes + long.CreateTruncating(key.Length) + (inline ? value.Length : 0);
                    var valuePosition = inline ? -1 : ReserveValuePosition(owner, value.Length);
                    BinaryPrimitives.WriteInt64LittleEndian(header[32..], valuePosition);
                    var position = Interlocked.Add(ref owner._generation.Tail, bytes) - bytes;
                    if (inline)
                    {
                        WriteInlineRecord(owner, position, header, key, value, populateReadCache);
                    }
                    else
                    {
                        RandomAccess.Write(owner.Handle, header, position);
                        WriteBounded(owner, owner.Handle, key, position + HeaderBytes, exclusive);

                        if (!value.IsEmpty)
                            WriteBounded(owner, owner._generation.Values, value, valuePosition, exclusive);
                    }

                    owner.BeforeHeadPublication?.Invoke();
                    if (owner._directory.Signatures is { } masks)
                        Volatile.Write(ref masks[bucket], byte.CreateTruncating(masks[bucket] | HeadTable.SignatureBit(hash)));
                    publishing = true;
                    HeadTable.PublishHead(owner, bucket, position);
                    if (!inline && !value.IsEmpty)
                        FileWriteback.HintWriteback(owner, valuePosition + value.Length);
                    else if (removed)
                        FileWriteback.HintTombstone(owner);
                }
                catch (IOException error) when (!publishing && ScratchCapacityException.IsSpaceExhausted(error))
                {
                    throw new ScratchCapacityException(error);
                }
                finally
                {
                    if (started)
                        owner._window.EndWrite(exclusive);
                }
            }
        }

        private static void AppendScratch(
            DiskStore owner,
            ulong hash,
            ReadOnlySpan<byte> key,
            ReadOnlySpan<byte> value,
            long expiresAt,
            bool removed,
            bool populateReadCache)
        {
            var scratch = owner._scratch!;
            var bucket = int.CreateTruncating(hash & uint.CreateTruncating(owner._directory.Mask));
            lock (scratch.WriteGate)
            {
                lock (owner._stripes[bucket % owner._stripes.Length])
                {
                    owner._generation.Extents!.CheckWriteFailure();
                    var inline = !removed && key.Length <= InlineKeyLimit && value.Length <= InlineWriteLimit;
                    var requested = HeaderBytes + long.CreateTruncating(key.Length) + value.Length;
                    scratch.Reserve(requested, removed);
                    var unused = requested;
                    var publishing = false;
                    try
                    {
                        Span<byte> header = stackalloc byte[HeaderBytes];
                        var valueOffset = value.IsEmpty ? 0 : owner._generation.ValueTail;
                        BinaryPrimitives.WriteInt64LittleEndian(header, HeadTable.ReadHead(owner, bucket));
                        BinaryPrimitives.WriteUInt64LittleEndian(header[8..], hash);
                        BinaryPrimitives.WriteInt64LittleEndian(header[16..], expiresAt);
                        BinaryPrimitives.WriteInt32LittleEndian(header[24..], key.Length);
                        BinaryPrimitives.WriteInt32LittleEndian(header[28..], removed ? -1 : value.Length);
                        BinaryPrimitives.WriteInt64LittleEndian(header[32..], inline ? -1 : valueOffset);
                        var position = WriteScratchRecord(owner, header, key, value, inline, populateReadCache, ref unused);

                        owner.BeforeHeadPublication?.Invoke();
                        if (owner._directory.Signatures is { } masks)
                            Volatile.Write(ref masks[bucket], byte.CreateTruncating(masks[bucket] | HeadTable.SignatureBit(hash)));
                        publishing = true;
                        HeadTable.PublishHead(owner, bucket, position);
                    }
                    catch (IOException error) when (!publishing && ScratchCapacityException.IsSpaceExhausted(error))
                    {
                        throw new ScratchCapacityException(error, owner._generation.Extents.HasCapacityFailure);
                    }
                    finally
                    {
                        scratch.Release(unused);
                    }
                }
            }
        }

        private static long WriteScratchRecord(
            DiskStore owner,
            ReadOnlySpan<byte> header,
            ReadOnlySpan<byte> key,
            ReadOnlySpan<byte> value,
            bool inline,
            bool populateReadCache,
            ref long unused)
        {
            var bytes = HeaderBytes + long.CreateTruncating(key.Length) + (inline ? value.Length : 0);
            owner._generation.AccountedBytes += bytes;
            unused -= bytes;
            var position = Interlocked.Add(ref owner._generation.Tail, bytes) - bytes;
            if (inline)
            {
                WriteInlineRecord(owner, position, header, key, value, populateReadCache);
                return position;
            }

            RandomAccess.Write(owner.Handle, header, position);
            if (!key.IsEmpty)
                RandomAccess.Write(owner.Handle, key, position + HeaderBytes);
            if (value.IsEmpty)
                return position;

            // A failed append can leave physical bytes. Keep their reservation until retirement.
            owner._generation.AccountedBytes += value.Length;
            unused -= value.Length;
            var valueOffset = owner._generation.ValueTail;
            try
            {
                owner._generation.Extents!.Write(valueOffset, value);
            }
            catch (ScratchCapacityException)
            {
                // The extent log either rejected the append or restored its original length.
                owner._generation.AccountedBytes -= value.Length;
                unused += value.Length;
                throw;
            }

            Volatile.Write(ref owner._generation.ValueTail, checked(valueOffset + value.Length));
            return position;
        }

        private static long ReserveValuePosition(DiskStore owner, int length) =>
            length == 0 ? 0 : Interlocked.Add(ref owner._generation.ValueTail, length) - length;

        private static void WriteBounded(DiskStore owner, SafeFileHandle destination, ReadOnlySpan<byte> bytes, long position, bool exclusive)
        {
            if (!exclusive)
            {
                if (!bytes.IsEmpty)
                    RandomAccess.Write(destination, bytes, position);
                return;
            }

            var slice = owner._window.Limit / 2;
            while (!bytes.IsEmpty)
            {
                var count = Math.Min(slice, bytes.Length);
                RandomAccess.Write(destination, bytes[..count], position);
                owner._window.Drain(owner.Sync);

                bytes = bytes[count..];
                position += count;
            }
        }

        private static void WriteInlineRecord(DiskStore owner, long position, ReadOnlySpan<byte> header, ReadOnlySpan<byte> key, ReadOnlySpan<byte> value, bool populateReadCache)
        {
            Span<byte> record = stackalloc byte[HeaderBytes + key.Length + value.Length];
            header.CopyTo(record);
            key.CopyTo(record[HeaderBytes..]);
            value.CopyTo(record[(HeaderBytes + key.Length)..]);
            RandomAccess.Write(owner.Handle, record, position);
            if (populateReadCache && key.Length <= 32 && value.Length <= 64)
                owner._recordsOwner?.Value.Add(position, record);
        }
    }

    private sealed class ScratchState : IDisposable
    {
        private readonly ScratchSpace _space;
        private long _deferredBytes;
        private Thread? _retirement;
        private ExceptionDispatchInfo? _retirementFailure;

        private ScratchState(ScratchSpace space)
        {
            _space = space;
        }

        internal ExtentLog.Writer Writer { get; } = new();
        internal Lock WriteGate { get; } = new();
        internal bool RetirementBusy => Volatile.Read(ref _retirement)?.IsAlive == true;

        public void Dispose() => Writer.Dispose();

        internal static ScratchState? Open(DiskStore owner, ScratchSpace? space)
        {
            if (space == null)
                return null;

            var bytes = owner._generation.Tail;
            if (!space.TryReserve(bytes, true))
                throw new ScratchCapacityException(new IOException("The scratch backing budget is exhausted."));

            ScratchState? scratch = null;
            try
            {
                scratch = new ScratchState(space);
                owner._generation.Extents = new ExtentLog(owner._generation.Path, 0, scratch.Writer, () => owner.BeforeExtentFlush?.Invoke());
                owner._generation.AccountedBytes = bytes;
                return scratch;
            }
            catch
            {
                space.Release(bytes);
                scratch?.Dispose();
                throw;
            }
        }

        internal void CheckRetirementFailure() => Volatile.Read(ref _retirementFailure)?.Throw();

        internal void DrainRetirement(ref bool interrupted)
        {
            if (Volatile.Read(ref _retirement) is { } retirement)
            {
                while (retirement.IsAlive)
                {
                    try
                    {
                        retirement.Join();
                    }
                    catch (ThreadInterruptedException)
                    {
                        interrupted = true;
                    }
                }
            }

            CheckRetirementFailure();
        }

        internal void QueueRetirement(Action cleanup)
        {
            var worker = new Thread(() =>
            {
                try
                {
                    cleanup();
                }
                catch (Exception error)
                {
                    _ = Interlocked.CompareExchange(ref _retirementFailure, ExceptionDispatchInfo.Capture(error), null);
                }
            })
            {
                IsBackground = true,
                Name = "Acorin generation retirement",
            };
            Volatile.Write(ref _retirement, worker);
            try
            {
                worker.Start();
            }
            catch
            {
                cleanup();
                throw;
            }
        }

        internal bool TryReserveCompaction(long bytes) => _space.TryReserveCompaction(bytes);

        internal void Reserve(long bytes, bool metadata)
        {
            if (!_space.TryReserve(bytes, metadata))
                throw new ScratchCapacityException();
        }

        internal void Release(long bytes)
        {
            if (bytes != 0)
                _space.Release(bytes);
        }

        internal void ReleaseOrDefer(long bytes, bool deferred)
        {
            if (deferred)
                _deferredBytes += bytes;
            else
                Release(bytes);
        }

        internal void ReleaseDeferred()
        {
            Release(_deferredBytes);
            _deferredBytes = 0;
        }
    }

    private sealed class CompactionCopy
    {
        private const int ScratchBytes = 16 * 1024;

        private readonly SafeFileHandle _index;

        private readonly long _now;

        private readonly byte[]? _signatures;

        private readonly DiskStore _source;

        private readonly SafeFileHandle _values;

        private Dictionary<(ulong Hash, int Length), List<long>>? _collisions;
        private Dictionary<(ulong Hash, int Length), long> _newest = [];
        private long _dirtyBytes;

        private long _examined;

        private long _indexEnd;

        private long _kept;

        private bool _useRangeWriteback;

        private long _valueEnd;

        internal CompactionCopy(DiskStore source, SafeFileHandle index, SafeFileHandle values, long now, byte[]? signatures)
        {
            _source = source;
            _index = index;
            _values = values;
            _now = now;
            _signatures = signatures;
            _indexEnd = (long.CreateTruncating(source._directory.Mask) + 1) * sizeof(long);
        }

        internal (long End, long ValueEnd, long Examined, long Kept) Progress => (_indexEnd, _valueEnd, _examined, _kept);

        internal long ReservedBytes { get; private set; }

        internal bool QuotaDenied { get; private set; }

        internal (long End, long Examined, long Kept) Copy(long[]? captured = null, uint[]? nextHeads = null)
        {
            if (captured == null)
                _source.Sync();
            ReserveCandidate(_indexEnd);
            RandomAccess.SetLength(_index, _indexEnd);
            var scratch = ArrayPool<byte>.Shared.Rent(3 * ScratchBytes);
            try
            {
                CopyDirectory(scratch.AsSpan(0, ScratchBytes), scratch.AsSpan(ScratchBytes, ScratchBytes), scratch.AsSpan(2 * ScratchBytes, ScratchBytes), captured, nextHeads);
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(scratch);
            }

            return (_indexEnd, _examined, _kept);
        }

        internal void FlushLegacyScratchCandidate()
        {
            if (_source._scratch != null)
                return;

            RandomAccess.FlushToDisk(_values);
            RandomAccess.FlushToDisk(_index);
        }

        internal void RefreshChangedBuckets(long[] captured, uint[]? nextHeads)
        {
            var appendDelta = _source._scratch != null;
            _dirtyBytes = 0;
            _useRangeWriteback = !appendDelta && OperatingSystem.IsLinux() && Environment.Is64BitProcess &&
                !_source._writeback.RangeUnavailable;

            // The initial copy already contains the visible record set at capture. Link
            // intervening records over that base, preserving deletes and expired writes.
            Span<byte> word = stackalloc byte[sizeof(long)];
            var scratch = ArrayPool<byte>.Shared.Rent(2 * ScratchBytes);
            try
            {
                for (var bucket = 0; bucket < captured.Length; bucket++)
                {
                    var current = HeadTable.ReadHead(_source, bucket);
                    if (current == captured[bucket])
                        continue;

                    var offset = long.CreateTruncating(bucket) * sizeof(long);
                    long baseHead = 0;
                    if (appendDelta)
                    {
                        RecordReader.ReadExactly(_index, word, offset);
                        baseHead = BinaryPrimitives.ReadInt64LittleEndian(word);
                    }
                    else
                    {
                        _signatures?[bucket] = 0;
                    }

                    var retained = CopyBucket(
                        bucket,
                        current,
                        scratch.AsSpan(0, ScratchBytes),
                        scratch.AsSpan(ScratchBytes, ScratchBytes),
                        appendDelta ? captured[bucket] : null,
                        baseHead);
                    nextHeads?[bucket] = HeadTable.EncodeDelta(retained, 0);
                    BinaryPrimitives.WriteInt64LittleEndian(word, retained);
                    RandomAccess.Write(_index, word, offset);
                }
            }
            finally
            {
                ArrayPool<byte>.Shared.Return(scratch);
            }
        }

        private void CopyDirectory(Span<byte> heads, Span<byte> left, Span<byte> right, long[]? captured, uint[]? nextHeads)
        {
            var bucketCount = _source._directory.Mask + 1;
            for (var first = 0; first < bucketCount;)
            {
                var count = Math.Min(bucketCount - first, heads.Length / sizeof(long));
                var batch = heads[..(count * sizeof(long))];
                var position = long.CreateTruncating(first) * sizeof(long);
                if (captured == null)
                    RecordReader.ReadExactly(_source, batch, position);
                var hasRetained = false;
                for (var i = 0; i < count; i++)
                {
                    var head = batch[(i * sizeof(long))..];
                    var bucket = first + i;
                    var oldHead = captured == null ? BinaryPrimitives.ReadInt64LittleEndian(head) : captured[bucket];
                    var retained = CopyBucket(bucket, oldHead, left, right);
                    BinaryPrimitives.WriteInt64LittleEndian(head, retained);
                    nextHeads?[bucket] = HeadTable.EncodeDelta(retained, 0);
                    hasRetained |= retained != 0;
                }

                if (hasRetained)
                {
                    RandomAccess.Write(_index, batch, position);
                    FlushIfDirty(batch.Length);
                }

                first += count;
            }
        }

        private void ReserveCandidate(long bytes)
        {
            if (_source._scratch is not { } scratch)
                return;
            if (!scratch.TryReserveCompaction(bytes))
            {
                QuotaDenied = true;
                throw new ScratchCapacityException(new IOException("The scratch compaction candidate reached its quota."));
            }

            ReservedBytes += bytes;
        }

        private void FlushIfDirty(long bytes)
        {
            if (_source._scratch != null)
                return;
            _dirtyBytes += bytes;
            if (_dirtyBytes < _source._window.Limit / 2)
                return;
            if (_useRangeWriteback)
            {
                try
                {
                    // A zero length covers the file through EOF, including rewritten directory heads.
                    FileWriteback.WriteRange(_values, 0, 0, 7);
                    FileWriteback.WriteRange(_index, 0, 0, 7);
                    _dirtyBytes = 0;
                    return;
                }
                catch (Exception error) when (error is EntryPointNotFoundException or PlatformNotSupportedException)
                {
                    _useRangeWriteback = false;
                }
            }

            RandomAccess.FlushToDisk(_values);
            RandomAccess.FlushToDisk(_index);
            _dirtyBytes = 0;
        }

        private long CopyBucket(int bucket, long first, Span<byte> left, Span<byte> right, long? capturedHead = null, long baseHead = 0)
        {
            var stop = capturedHead.GetValueOrDefault();
            if (first == stop)
                return baseHead;

            ResetKeyIndex();
            Span<byte> header = stackalloc byte[HeaderBytes];
            var newHead = baseHead;
            for (var current = first; current != stop;)
            {
                if (current < stop)
                    throw new InvalidDataException("Acorin could not reach the captured bucket head.");

                RecordReader.ReadHeader(_source, current, header);
                _examined++;
                var older = BinaryPrimitives.ReadInt64LittleEndian(header);
                var expiry = BinaryPrimitives.ReadInt64LittleEndian(header[16..]);
                var keySize = BinaryPrimitives.ReadInt32LittleEndian(header[24..]);
                var valueSize = BinaryPrimitives.ReadInt32LittleEndian(header[28..]);
                var hash = BinaryPrimitives.ReadUInt64LittleEndian(header[8..]);
                var masksOlder = valueSize < 0 || (expiry != 0 && _now >= expiry);
                if (IsNewestKey(current, (hash, keySize), left, right) && (!masksOlder || capturedHead != null))
                {
                    if (masksOlder)
                    {
                        valueSize = -1;
                        BinaryPrimitives.WriteInt32LittleEndian(header[28..], valueSize);
                    }

                    BinaryPrimitives.WriteInt64LittleEndian(header, newHead);
                    newHead = _indexEnd;
                    CopyRecord(current, keySize, valueSize, header, left, right);
                    _signatures?[bucket] |= HeadTable.SignatureBit(hash);
                    _kept++;
                }

                current = older;
            }

            return newHead;
        }

        private void ResetKeyIndex()
        {
            if (_newest.Count > 256)
            {
                _newest = [];
                _collisions = null;
                return;
            }

            _newest.Clear();
            _collisions?.Clear();
        }

        private bool IsNewestKey(long current, (ulong Hash, int Length) key, Span<byte> left, Span<byte> right)
        {
            // Remember tombstones and expired versions too: they shadow every older value for the same key.
            if (_newest.TryAdd(key, current))
                return true;

            var newest = _newest[key];
            if (RecordReader.KeysEqual(_source, newest, current, key.Length, left, right))
                return false;

            // Same hash and length can still represent different keys.
            var collisions = _collisions ??= [];
            if (!collisions.TryGetValue(key, out var offsets))
            {
                collisions.Add(key, [current]);
                return true;
            }

            foreach (var offset in CollectionsMarshal.AsSpan(offsets))
            {
                if (RecordReader.KeysEqual(_source, offset, current, key.Length, left, right))
                    return false;
            }

            offsets.Add(current);
            return true;
        }

        private void CopyBytes(SafeFileHandle to, long sourcePosition, long targetPosition, long count, Span<byte> scratch, bool external = false)
        {
            while (count > 0)
            {
                var bytes = int.CreateTruncating(Math.Min(count, scratch.Length));
                if (external)
                    RecordReader.ReadValueExactly(_source, scratch[..bytes], sourcePosition);
                else
                    RecordReader.ReadExactly(_source, scratch[..bytes], sourcePosition);
                RandomAccess.Write(to, scratch[..bytes], targetPosition);
                FlushIfDirty(bytes);
                count -= bytes;
                sourcePosition += bytes;
                targetPosition += bytes;
            }
        }

        private void CopyRecord(long current, int keySize, int valueSize, Span<byte> header, Span<byte> left, Span<byte> right)
        {
            var previousOffset = BinaryPrimitives.ReadInt64LittleEndian(header[32..]);
            var inline = keySize <= InlineKeyLimit && valueSize is >= 0 and <= InlineWriteLimit;
            var externalOffset = valueSize < 0 ? 0 : _valueEnd;
            var valueOffset = inline ? -1 : externalOffset;
            ReserveCandidate(HeaderBytes + long.CreateTruncating(keySize) + Math.Max(valueSize, 0));
            _source.BeforeScratchCandidateWrite?.Invoke();
            BinaryPrimitives.WriteInt64LittleEndian(header[32..], valueOffset);
            RandomAccess.Write(_index, header, _indexEnd);
            FlushIfDirty(header.Length);
            CopyBytes(_index, current + HeaderBytes, _indexEnd + HeaderBytes, keySize, left);
            if (valueSize > 0)
            {
                CopyBytes(
                    inline ? _index : _values,
                    previousOffset == -1 ? current + HeaderBytes + keySize : previousOffset,
                    inline ? _indexEnd + HeaderBytes + keySize : _valueEnd,
                    valueSize,
                    right,
                    previousOffset != -1);
                if (!inline)
                    _valueEnd += valueSize;
            }

            _indexEnd = checked(_indexEnd + HeaderBytes + keySize + (inline ? valueSize : 0));
        }
    }
}
