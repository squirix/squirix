using System;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Journaling;

/// <summary>Verifies the next-sequence scan over journal segments.</summary>
[Immutable]
public sealed class JournalRecoveryScanSequenceTests : IsolatedStorageTestBase
{
    private const byte UnassignedOpcode = 9;

    /// <summary>A checksum mismatch fails the scan.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes when the assertion finishes.</returns>
    [Test]
    public async Task ChecksumMismatchFailsScan(CancellationToken cancellationToken)
    {
        WriteSegment(1, 1UL, 2UL, 3UL, 4UL);
        var path = BinaryJournalTestSegmentWriter.SegmentPath(Dir, 1);
        var bytes = await File.ReadAllBytesAsync(path, cancellationToken);
        bytes[^(WalBlockHeader.TrailerSize + 1)] ^= 0xFF;
        await File.WriteAllBytesAsync(path, bytes, cancellationToken);

        var failure = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (Manifest: NewManifest(1, 1), Persistence: NewPersistence()),
            static state => _ = JournalCoordinatorFactory.PrepareHosted(state.Persistence, state.Manifest, [], CancellationToken.None));

        _ = await Assert.That(failure.Message).Contains("Invalid WAL payload checksum", StringComparison.Ordinal);
    }

    /// <summary>A directory without segments yields the manifest baseline.</summary>
    /// <returns>A task that completes when the assertion finishes.</returns>
    [Test]
    public async Task EmptyJournalYieldsBaseline()
    {
        var next = JournalCoordinatorFactory.PrepareHosted(NewPersistence(), NewManifest(1, 1), [], CancellationToken.None).NextSequence;

        _ = await Assert.That(next).IsEqualTo(1UL);
    }

    /// <summary>A continuous prefix across multiple published segments determines the next sequence.</summary>
    /// <returns>A task that completes when the assertion finishes.</returns>
    [Test]
    public async Task SeveralSegmentsYieldHighestSequence()
    {
        WriteSegment(1, 1UL, 2UL, 3UL, 4UL);
        WriteSegment(2, 5UL, 6UL, 7UL);
        WriteSegment(3, 8UL, 9UL);

        var next = JournalCoordinatorFactory.PrepareHosted(NewPersistence(), NewManifest(3, 1), [], CancellationToken.None).NextSequence;

        _ = await Assert.That(next).IsEqualTo(10UL);
    }

    /// <summary>A torn tail of the last segment is ignored.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes when the assertion finishes.</returns>
    [Test]
    public async Task TornTailIsIgnored(CancellationToken cancellationToken)
    {
        WriteSegment(1, 1UL, 2UL, 3UL, 4UL);
        var path = BinaryJournalTestSegmentWriter.SegmentPath(Dir, 1);
        var tornFrame = TornHeader();
        var bytes = await File.ReadAllBytesAsync(path, cancellationToken);
        Array.Resize(ref bytes, bytes.Length + tornFrame.Length);
        tornFrame.CopyTo(bytes, bytes.Length - tornFrame.Length);
        await File.WriteAllBytesAsync(path, bytes, cancellationToken);

        var next = JournalCoordinatorFactory.PrepareHosted(NewPersistence(), NewManifest(1, 1), [], CancellationToken.None).NextSequence;

        _ = await Assert.That(next).IsEqualTo(5UL);
    }

    /// <summary>A frame with an unassigned opcode fails the scan with the segment read failure.</summary>
    /// <param name="cancellationToken">Test cancellation.</param>
    /// <returns>A task that completes when the assertion finishes.</returns>
    [Test]
    public async Task UnassignedOpcodeFailsScan(CancellationToken cancellationToken)
    {
        await WalTestJournal.WriteUnknownOpcodeAsync(Dir, UnassignedOpcode, cancellationToken, BinaryJournalTestSegmentWriter.BuildPutRecord(2, "b", "v"));

        var failure = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (Manifest: NewManifest(1, 1), Persistence: NewPersistence()),
            static state => _ = JournalCoordinatorFactory.PrepareHosted(state.Persistence, state.Manifest, [], CancellationToken.None));

        _ = await Assert.That(failure.Message).Contains("Unknown journal opcode", StringComparison.Ordinal);
    }

    private static State NewManifest(int currentJournal, ulong nextSequence) => new() { CurrentJournal = currentJournal, NextSequence = nextSequence };

    private static byte[] TornHeader()
    {
        Span<byte> header = stackalloc byte[WalBlockHeader.Size];
        WalBlockHeader.Write(header, 5, 1, 64, 0);
        return [.. header[..6]];
    }

    private PersistenceOptions NewPersistence() => new() { DataDir = Dir, JournalMaxSegmentMb = 16 };

    private void WriteSegment(int index, params ReadOnlySpan<ulong> sequences)
    {
        var records = new JournalRecord[sequences.Length];
        for (var i = 0; i < sequences.Length; i++)
            records[i] = BinaryJournalTestSegmentWriter.BuildPutRecord(sequences[i], "k" + i.ToString(CultureInfo.InvariantCulture), "v");

        WalTestJournal.WriteSegment(BinaryJournalTestSegmentWriter.SegmentPath(Dir, index), records);
    }
}
