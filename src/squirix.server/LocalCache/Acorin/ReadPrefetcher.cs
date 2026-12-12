using System;
using System.IO;
using System.Numerics;
using System.Runtime.InteropServices;
using System.Threading;
using Microsoft.Win32.SafeHandles;

namespace Squirix.Server.LocalCache.Acorin;

internal sealed class ReadPrefetcher
{
    private const int RegionBytes = 32 * 4096;

    private readonly long[] _history;

    private readonly int _threshold;

    private long _errors;

    private long _populated;

    private int _populating;

    internal ReadPrefetcher(int threshold, int slots)
    {
        _threshold = threshold;
        _history = new long[slots];
    }

    internal long Errors => Interlocked.Read(ref _errors);

    internal long Populated => Interlocked.Read(ref _populated);

    internal void RecordRead(SafeFileHandle file, long offset)
    {
        var region = offset / RegionBytes;
        if (region >= uint.MaxValue)
            return;
        var tag = (region + 1) << 32;
        var bit = 1u << int.CreateTruncating((offset >> 12) & 31);
        var table = _history;
        ref var slot = ref table[int.CreateTruncating(region) & (table.Length - 1)];
        while (true)
        {
            var before = Volatile.Read(ref slot);
            var mask = (before & ~0xffffffffL) == tag ? uint.CreateTruncating(before) : 0;
            if ((mask & bit) != 0)
                return;
            var updated = mask | bit;
            var after = updated == uint.MaxValue ? 0 : tag | updated;
            if (Interlocked.CompareExchange(ref slot, after, before) != before)
                continue;
            if (BitOperations.PopCount(updated) != _threshold || Interlocked.CompareExchange(ref _populating, 1, 0) != 0)
                return;
            try
            {
                Populate(file, region * RegionBytes);
            }
            catch (IOException)
            {
                _ = Interlocked.Increment(ref _errors);
            }
            finally
            {
                Volatile.Write(ref _populating, 0);
            }

            return;
        }
    }

    internal void Reset() => Array.Clear(_history);

    [DllImport("libc", EntryPoint = "madvise")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    private static extern int Advise(nint start, nuint length, int advice);

    [DllImport("libc", EntryPoint = "mmap64")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    private static extern nint Map(nint at, nuint length, int protection, int flags, SafeFileHandle fd, long offset);

    [DllImport("libc", EntryPoint = "munmap")]
    [DefaultDllImportSearchPaths(DllImportSearchPath.SafeDirectories)]
    private static extern int Unmap(nint start, nuint length);

    private void Populate(SafeFileHandle file, long start)
    {
        var count = Math.Min(RegionBytes, RandomAccess.GetLength(file) - start);
        if (count <= 0)
            return;
        var mapping = Map(0, nuint.CreateTruncating(count), 1, 1, file, start);
        if (mapping == -1)
        {
            _ = Interlocked.Increment(ref _errors);
            return;
        }

        try
        {
            _ = Advise(mapping, nuint.CreateTruncating(count), 22) == 0 ? Interlocked.Increment(ref _populated) : Interlocked.Increment(ref _errors);
        }
        finally
        {
            if (Unmap(mapping, nuint.CreateTruncating(count)) != 0)
                _ = Interlocked.Increment(ref _errors);
        }
    }
}
