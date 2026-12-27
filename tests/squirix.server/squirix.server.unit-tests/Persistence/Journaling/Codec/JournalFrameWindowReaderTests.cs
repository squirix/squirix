using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Attributes;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Codec;

/// <summary>Verifies the windowed frame reader yields exactly the results of the per-frame reader for every file layout.</summary>
[Immutable]
public sealed class JournalFrameWindowReaderTests : ServerUnitTestBase
{
    private const int EdgeBytes = 12;
    private const int LargeFrameStep = 251;
    private const int LargePayloadBytes = 5_000;

    private static ReadOnlySpan<int> WindowSizes => [JournalFrameEnvelope.HeaderSize, 7, 64, 1_024, JournalFrameWindowReader.DefaultWindowSize];

    /// <summary>Reading frames already buffered moves no bytes, including backward and repeated reads.</summary>
    [Test]
    public async Task BufferedFramesDoNotMoveWindow()
    {
        var bytes = BuildFrames(Repeat(17, 40));
        var path = await WriteTempAsync(bytes);
        try
        {
            using var handle = OpenRead(path);
            using var reader = new JournalFrameWindowReader(handle, bytes.Length, bytes.Length);
            var frameSize = JournalFrameEnvelope.TotalLength(17);
            for (var i = 0; i < 40; i++)
            {
                var result = reader.ReadNext(i * frameSize, out var buffer, out var length);
                _ = await Assert.That(result.Status).IsEqualTo(JournalFrameReadStatus.Success);
                _ = await Assert.That(Convert.ToHexString(buffer!.AsSpan(0, length)))
                                .IsEqualTo(Convert.ToHexString(bytes.AsSpan((i * frameSize) + JournalFrameEnvelope.HeaderSize, 17)));
            }

            _ = await Assert.That(reader.CompactedBytes).IsEqualTo(0L);
            foreach (var i in new[] { 3, 3, 20, 1, 39 })
            {
                var result = reader.ReadNext(i * frameSize, out var buffer, out var length);
                _ = await Assert.That(result.NextFrameOffset).IsEqualTo(long.CreateChecked((i + 1) * frameSize));
                _ = await Assert.That(Convert.ToHexString(buffer!.AsSpan(0, length)))
                                .IsEqualTo(Convert.ToHexString(bytes.AsSpan((i * frameSize) + JournalFrameEnvelope.HeaderSize, 17)));
            }
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>Verifies a flipped checksum byte and a flipped payload byte classify like the per-frame reader.</summary>
    [Test]
    public async Task CorruptedFramesMatchReference()
    {
        var bytes = BuildFrames(10, 40, 3, 70);
        var secondFrameStart = JournalFrameEnvelope.TotalLength(10);
        var secondFrameEnd = secondFrameStart + JournalFrameEnvelope.TotalLength(40);
        byte[] crcFlipped = [.. bytes];
        crcFlipped[secondFrameEnd - 1] ^= 0xFF;
        byte[] payloadFlipped = [.. bytes];
        payloadFlipped[secondFrameStart + JournalFrameEnvelope.HeaderSize] ^= 0x01;

        _ = await Assert.That(await CompareAllAsync(crcFlipped, crcFlipped.Length)).IsEqualTo(string.Empty);
        _ = await Assert.That(await CompareAllAsync(payloadFlipped, payloadFlipped.Length)).IsEqualTo(string.Empty);
    }

    /// <summary>Verifies an empty file and files shorter than a frame header match the per-frame reader.</summary>
    [Test]
    public async Task EmptyAndHeaderOnlyFilesMatchReference()
    {
        var bytes = BuildFrames(10);
        for (var length = 0; length <= JournalFrameEnvelope.HeaderSize; length++)
            _ = await Assert.That(await CompareAllAsync(bytes, length)).IsEqualTo(string.Empty);
    }

    /// <summary>Verifies a file cut at every byte of a frame larger than the windows matches the per-frame reader.</summary>
    [Test]
    public async Task LargeFrameTruncationMatchesReference()
    {
        var bytes = BuildFrames(10, LargePayloadBytes);
        var largeFrameStart = JournalFrameEnvelope.TotalLength(10);
        for (var length = largeFrameStart; length <= bytes.Length; length++)
        {
            var inFrame = length - largeFrameStart;
            var isEdge = inFrame <= EdgeBytes || bytes.Length - length <= EdgeBytes;
            if (isEdge || inFrame % LargeFrameStep == 0)
                _ = await Assert.That(await CompareAllAsync(bytes, length)).IsEqualTo(string.Empty);
        }
    }

    /// <summary>Verifies an oversized or negative declared length matches the per-frame reader.</summary>
    [Test]
    public async Task OversizedLengthMatchesReference()
    {
        var valid = BuildFrames(10, 20);
        foreach (var declared in new[] { int.MaxValue, JournalSegmentLimits.MaxFramePayloadBytes + 1, -1, int.MinValue })
        {
            var bytes = new byte[valid.Length + 16];
            valid.CopyTo(bytes, 0);
            BinaryPrimitives.WriteInt32LittleEndian(bytes.AsSpan(valid.Length), declared);
            _ = await Assert.That(await CompareAllAsync(bytes, bytes.Length)).IsEqualTo(string.Empty);
        }
    }

    /// <summary>Verifies a file cut at every byte of its last frame matches the per-frame reader, including a file that is longer than the known length.</summary>
    [Test]
    public async Task TruncationAtEveryByteMatchesReference()
    {
        var bytes = BuildFrames(10, 40, 3, 100);
        var lastFrameStart = bytes.Length - JournalFrameEnvelope.TotalLength(100);
        for (var length = lastFrameStart; length <= bytes.Length; length++)
            _ = await Assert.That(await CompareAllAsync(bytes, length)).IsEqualTo(string.Empty);
    }

    /// <summary>Verifies valid files with frames crossing window boundaries and a frame larger than the window match the per-frame reader.</summary>
    [Test]
    public async Task ValidFilesMatchReference()
    {
        var layouts = new[]
        {
            BuildFrames(1),
            BuildFrames(0, 0, 0),
            BuildFrames(1, 2, 3, 5, 8, 13, 21, 34, 55, 89, 144, 233),
            BuildFrames(10, LargePayloadBytes, 10, 300, LargePayloadBytes * 3, 1),
            BuildFrames(Repeat(17, 500)),
        };
        foreach (var bytes in layouts)
            _ = await Assert.That(await CompareAllAsync(bytes, bytes.Length)).IsEqualTo(string.Empty);
    }

    /// <summary>A detached frame cannot be reused by the next read. Pooled buffers and partial suffixes stay private.</summary>
    [Test]
    public async Task DetachedFrameSurvivesNextRead()
    {
        const int size = (32 * 1024 * 1024) + 1;
        var bytes = BuildFrames(size, 16);
        var path = await WriteTempAsync(bytes);
        try
        {
            using var handle = OpenRead(path);
            using var reader = new JournalFrameWindowReader(handle, bytes.Length);
            var first = reader.ReadNext(0, out var buffer, out var length);
            _ = await Assert.That(first.Status).IsEqualTo(JournalFrameReadStatus.Success);
            _ = await Assert.That(reader.DetachEntryBuffer(buffer.AsSpan(0, length - 1))).IsNull();
            var owned = reader.DetachEntryBuffer(buffer.AsSpan(1));
            _ = await Assert.That(ReferenceEquals(owned, buffer)).IsTrue();
            _ = await Assert.That(reader.DetachEntryBuffer(buffer)).IsNull();

            var second = reader.ReadNext(first.NextFrameOffset, out var next, out var nextLength);
            _ = await Assert.That(second.Status).IsEqualTo(JournalFrameReadStatus.Success);
            _ = await Assert.That(reader.DetachEntryBuffer(next.AsSpan(0, nextLength))).IsNull();
            _ = await Assert.That(owned.AsSpan().SequenceEqual(bytes.AsSpan(JournalFrameEnvelope.HeaderSize, size))).IsTrue();
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>A frame larger than the pool limit must not allocate its body during a scan.</summary>
    [Test]
    public async Task ScanMemoryIsBoundedByWindow()
    {
        const int payloadSize = (32 * 1024 * 1024) + 1;
        var bytes = new byte[JournalFrameEnvelope.TotalLength(payloadSize)];
        JournalFraming.SealFrame(bytes);
        var path = await WriteTempAsync(bytes);
        try
        {
            using var handle = OpenRead(path);
            using var reader = new JournalFrameWindowReader(handle, bytes.Length);
            var before = GC.GetAllocatedBytesForCurrentThread();
            var result = reader.ScanNext(0, [], out var length);
            var allocated = GC.GetAllocatedBytesForCurrentThread() - before;

            _ = await Assert.That(result.Status).IsEqualTo(JournalFrameReadStatus.Success);
            _ = await Assert.That(length).IsEqualTo(payloadSize);
            _ = await Assert.That(allocated).IsLessThan(JournalFrameWindowReader.DefaultWindowSize);
        }
        finally
        {
            File.Delete(path);
        }
    }

    /// <summary>Corruption outside both the prefix and first window must fail even with a valid following frame.</summary>
    [Test]
    public async Task ScanChecksLastPayloadByte()
    {
        var bytes = BuildFrames(JournalFrameWindowReader.DefaultWindowSize + EdgeBytes, 10);
        bytes[bytes.Length - JournalFrameEnvelope.TotalLength(10) - JournalFrameEnvelope.FooterSize - 1] ^= 1;
        var path = await WriteTempAsync(bytes);
        try
        {
            using var handle = OpenRead(path);
            using var reader = new JournalFrameWindowReader(handle, bytes.Length);
            var result = reader.ScanNext(0, [], out _);
            _ = await Assert.That(result.Status).IsEqualTo(JournalFrameReadStatus.ChecksumMismatch);
            _ = await Assert.That(result.NextFrameOffset).IsEqualTo(0L);
        }
        finally
        {
            File.Delete(path);
        }
    }

    private static byte[] BuildFrames(params ReadOnlySpan<int> payloadLengths)
    {
        var total = 0;
        foreach (var payloadLength in payloadLengths)
            total += JournalFrameEnvelope.TotalLength(payloadLength);

        var bytes = new byte[total];
        var offset = 0;
        var seed = 1;
        foreach (var payloadLength in payloadLengths)
        {
            var frame = bytes.AsSpan(offset, JournalFrameEnvelope.TotalLength(payloadLength));
            var payload = frame.Slice(JournalFrameEnvelope.HeaderSize, payloadLength);
            for (var i = 0; i < payload.Length; i++)
                payload[i] = byte.CreateTruncating(seed + (i * 31));

            JournalFraming.SealFrame(frame);
            offset += frame.Length;
            seed++;
        }

        return bytes;
    }

    /// <summary>Compares both readers over the first <paramref name="visibleLength" /> bytes with every window size.</summary>
    /// <param name="bytes">The full file content.</param>
    /// <param name="visibleLength">The number of leading bytes that exist; the windowed reader is given the full file with this known length.</param>
    /// <returns>An empty string when the sequences match, otherwise a description of the first difference.</returns>
    private static async Task<string> CompareAllAsync(byte[] bytes, int visibleLength)
    {
        var cutPath = await WriteTempAsync(bytes[..visibleLength]);
        var fullPath = await WriteTempAsync(bytes);
        try
        {
            return CompareWindows(cutPath, fullPath, visibleLength);
        }
        finally
        {
            File.Delete(cutPath);
            File.Delete(fullPath);
        }
    }

    private static string CompareWindows(string cutPath, string fullPath, int visibleLength)
    {
        using var cutHandle = OpenRead(cutPath);
        using var fullHandle = OpenRead(fullPath);
        var expected = ReadWithPerFrameReader(cutHandle);
        foreach (var windowSize in WindowSizes)
        {
            var actual = ReadWithWindowReader(fullHandle, visibleLength, windowSize);
            if (expected.Count != actual.Count)
                return $"length {visibleLength} window {windowSize}: {expected.Count} results expected, {actual.Count} read.";

            for (var i = 0; i < expected.Count; i++)
            {
                if (!string.Equals(expected[i], actual[i], StringComparison.Ordinal))
                    return $"length {visibleLength} window {windowSize} result {i}: expected '{expected[i]}' but read '{actual[i]}'.";
            }
        }

        return string.Empty;
    }

    private static string Describe(JournalFrameReadResult result, int payloadLength, ReadOnlySpan<byte> payload) =>
        $"{result.Status}|{result.NextFrameOffset}|{payloadLength}|{Convert.ToHexString(payload)}";

    private static SafeFileHandle OpenRead(string path) => File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete, FileOptions.SequentialScan);

    private static List<string> ReadWithPerFrameReader(SafeFileHandle handle)
    {
        var results = new List<string>();
        long offset = 0;
        var fileLength = RandomAccess.GetLength(handle);
        while (true)
        {
            var result = JournalFrameReader.ReadNext(handle, offset, fileLength, out var buffer, out var payloadLength);
            results.Add(Describe(result, payloadLength, buffer == null ? [] : buffer.AsSpan(0, payloadLength)));
            if (buffer != null)
                ArrayPool<byte>.Shared.Return(buffer);

            if (result.Status != JournalFrameReadStatus.Success)
                return results;

            offset = result.NextFrameOffset;
        }
    }

    private static List<string> ReadWithWindowReader(SafeFileHandle handle, long fileLength, int windowSize)
    {
        var results = new List<string>();
        using var reader = new JournalFrameWindowReader(handle, fileLength, windowSize);
        using var scanner = new JournalFrameWindowReader(handle, fileLength, windowSize);
        Span<byte> prefix = stackalloc byte[BinaryJournalCodec.FixedPrefixSize];
        long offset = 0;
        while (true)
        {
            var result = reader.ReadNext(offset, out var buffer, out var payloadLength);
            var scan = scanner.ScanNext(offset, prefix, out var scannedLength);
            var count = Math.Min(prefix.Length, payloadLength);
            if (scan != result || scannedLength != payloadLength)
                results.Add($"Scan differs at {offset}: {scan}, length {scannedLength}.");
            if (buffer != null && !prefix[..count].SequenceEqual(buffer.AsSpan(0, count)))
                results.Add($"Scan prefix differs at {offset}.");
            results.Add(Describe(result, payloadLength, buffer == null ? [] : buffer.AsSpan(0, payloadLength)));
            if (result.Status != JournalFrameReadStatus.Success)
                return results;

            offset = result.NextFrameOffset;
        }
    }

    private static int[] Repeat(int value, int count)
    {
        var values = new int[count];
        Array.Fill(values, value);
        return values;
    }

    private static async Task<string> WriteTempAsync(byte[] bytes)
    {
        var path = Path.Join(Path.GetTempPath(), "jfw-" + Guid.NewGuid().ToString("N"));
        await File.WriteAllBytesAsync(path, bytes, CancellationToken.None);
        return path;
    }
}
