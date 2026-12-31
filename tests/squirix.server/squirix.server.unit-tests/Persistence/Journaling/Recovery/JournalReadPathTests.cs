using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling.Recovery;

/// <summary>File handle ownership of the journal replay enumerator.</summary>
[Immutable]
public sealed class JournalReadPathTests : IsolatedStorageTestBase
{
    /// <summary>Stopping enumeration early releases the active segment without waiting for another read.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task EarlyDisposeReleasesActiveFile(CancellationToken cancellationToken)
    {
        var path = BinaryJournalTestSegmentWriter.SegmentPath(Dir, 1);
        WalTestJournal.WriteSegment(path, BinaryJournalTestSegmentWriter.BuildPutRecord(1, "k", "v"), BinaryJournalTestSegmentWriter.BuildPutRecord(2, "b", "v"));
        using (var records = WalTestJournal.Replay(Dir, cancellationToken).GetEnumerator())
        {
            _ = await Assert.That(records.MoveNext()).IsTrue();
            _ = await Assert.That(records.Current.Sequence).IsEqualTo(1UL);
        }

        using var exclusive = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
        _ = await Assert.That(exclusive.IsInvalid).IsFalse();
    }

    /// <summary>Changing a verified WAL file must fail replay and release the read handle immediately.</summary>
    /// <param name="truncate">Remove the last byte instead of damaging the block checksum.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReplayRejectsChangedPrefix(bool truncate, CancellationToken cancellationToken)
    {
        var path = BinaryJournalTestSegmentWriter.SegmentPath(Dir, 1);
        WalTestJournal.WriteSegment(path, BinaryJournalTestSegmentWriter.BuildPutRecord(1, "k", "v"));
        var plan = WalTestJournal.Replay(Dir, cancellationToken);
        var bytes = await File.ReadAllBytesAsync(path, cancellationToken);
        if (truncate)
            Array.Resize(ref bytes, bytes.Length - 1);
        else
            bytes[^(sizeof(ulong) + 1)] ^= 0xFF;
        await File.WriteAllBytesAsync(path, bytes, cancellationToken);

        using var records = plan.GetEnumerator();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(records, static iterator => _ = iterator.MoveNext());
        using var exclusive = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
        _ = await Assert.That(exclusive.IsInvalid).IsFalse();
    }

    /// <summary>A segment rejected for an invalid header leaves no open handle behind, so the file can be taken exclusively right away.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReadAllReleasesSegmentOnBadHeader(CancellationToken cancellationToken)
    {
        var path = BinaryJournalTestSegmentWriter.SegmentPath(Dir, 1);
        WalTestJournal.WriteSegment(path, BinaryJournalTestSegmentWriter.BuildPutRecord(1UL, "k", "v"));
        BinaryJournalTestSegmentWriter.SetHeaderVersion(path, byte.MaxValue);

        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            Dir,
            cancellationToken,
            static (dataDirectory, token) =>
            {
                using var records = WalTestJournal.Replay(dataDirectory, token).GetEnumerator();
                while (records.MoveNext())
                    _ = records.Current;
            });

        using var exclusive = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
        _ = await Assert.That(exclusive.IsInvalid).IsFalse();
    }
}
