using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Shared fixtures for journal startup repair tests.</summary>
public abstract class JournalStartupRepairTestBase : IsolatedStorageTestBase
{
    private int _current = 1;

    private protected static byte[] BadHeader() => [0x42, 0x41, 0x44, 0x21, WalBlockHeader.Segment[^1]];

    private protected static byte[] Concat(params ReadOnlySpan<byte[]> parts)
    {
        var total = 0;
        foreach (var part in parts)
            total += part.Length;

        var result = new byte[total];
        var offset = 0;
        foreach (var part in parts)
        {
            part.CopyTo(result, offset);
            offset += part.Length;
        }

        return result;
    }

    private protected static async Task<bool> FileEqualsAsync(string path, byte[] expected, CancellationToken cancellationToken) =>
        (await File.ReadAllBytesAsync(path, cancellationToken)).AsSpan().SequenceEqual(expected);

    private protected static byte[] GoodHeader() => [.. WalBlockHeader.Segment];

    private protected static bool IsSingleRepair(IReadOnlyList<JournalRepair> repairs, string path, JournalRepairKind kind, long originalLength, long discardedBytes) =>
        repairs.Count == 1 && repairs[0] == new JournalRepair(path, kind, originalLength, discardedBytes);

    private protected static byte[] OversizedLength(int segmentIndex)
    {
        Span<byte> bytes = stackalloc byte[WalBlockHeader.Size];
        WalBlockHeader.Write(bytes, Convert.ToUInt64(segmentIndex) + 1, 1, int.MaxValue, 0);
        return [.. bytes];
    }

    private protected static byte[] BuildBlock(int segmentIndex, ulong sequence, string key)
    {
        var record = BinaryJournalTestSegmentWriter.BuildPutRecord(sequence, key, "v");
        var block = PreparedWalBlock.Prepare([record]);
        var bytes = new byte[block.TotalLength];
        block.CopyTo(bytes, sequence + Convert.ToUInt64(segmentIndex - 1));
        return bytes;
    }

    private protected int CountRecords(int segmentIndex)
    {
        var recovery = JournalCoordinatorFactory.PrepareHosted(NewPersistence(Dir), NewManifest(), [], CancellationToken.None);
        var count = 0;
        foreach (var record in recovery.Replay(CancellationToken.None))
        {
            if (record.Sequence >= Convert.ToUInt64(segmentIndex))
                count++;
        }

        return count;
    }

    private protected IReadOnlyList<JournalRepair> Prepare()
    {
        var repairs = new List<JournalRepair>();
        _ = JournalCoordinatorFactory.PrepareHosted(NewPersistence(Dir), NewManifest(), repairs, CancellationToken.None);
        return repairs;
    }

    private protected InvalidDataException Repair() => NodeExceptionAssert.For<InvalidDataException>().Throws(
        (Manifest: NewManifest(), Persistence: NewPersistence(Dir)),
        static state => JournalCoordinatorFactory.PrepareHosted(state.Persistence, state.Manifest, [], CancellationToken.None));

    private protected async Task<string> WriteSegmentFileAsync(int segmentIndex, byte[] content, CancellationToken cancellationToken)
    {
        _current = segmentIndex;
        if (segmentIndex == 2)
            WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(Dir, 1), BinaryJournalTestSegmentWriter.BuildPutRecord(1, "seed", "v"));

        var path = BinaryJournalTestSegmentWriter.SegmentPath(Dir, segmentIndex);
        await File.WriteAllBytesAsync(path, content, cancellationToken);
        return path;
    }

    private static PersistenceOptions NewPersistence(string dataDir) => new() { DataDir = dataDir, JournalMaxSegmentMb = 16 };

    private State NewManifest() => new() { CurrentJournal = _current, NextSequence = 1 };
}
