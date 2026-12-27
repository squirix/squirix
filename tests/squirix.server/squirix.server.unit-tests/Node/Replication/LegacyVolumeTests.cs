using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.TestKit.IO;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Legacy volumes are detected without parsing the old stamp.</summary>
public sealed class LegacyVolumeTests : ServerUnitTestBase
{
    /// <summary>A locked stamp is recognized without reading or changing its contents.</summary>
    /// <param name="length">Length of the opaque marker.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(54)]
    [Arguments(257)]
    public async Task DetectsLockedMarker(int length, CancellationToken token)
    {
        using var dir = new TempDirectory("squirix-legacy-marker");
        var path = Path.Join(dir, "topology.stamp");
        _ = await Assert.That(LegacyVolume.HasStamp(dir)).IsFalse();
        var bytes = new byte[length];
        Array.Fill<byte>(bytes, 0x5A);
        await File.WriteAllBytesAsync(path, bytes, token);
        using (File.OpenHandle(path, FileMode.Open, FileAccess.Read, FileShare.None))
            _ = await Assert.That(LegacyVolume.HasStamp(dir)).IsTrue();

        var after = await File.ReadAllBytesAsync(path, token);
        _ = await Assert.That(after.AsSpan().SequenceEqual(bytes)).IsTrue();
    }

    /// <summary>Only journal segment files count as durable cache journal state; the stamp and other files do not.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JournalStateDetectsSegmentFiles(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-stamp-journal-state");
        await File.WriteAllBytesAsync(Path.Join(dir, LegacyVolume.StampFileName), [], cancellationToken);
        await File.WriteAllBytesAsync(Path.Join(dir, "notes.txt"), [1], cancellationToken);

        _ = await Assert.That(LegacyVolume.HasDurableCacheJournalState(dir)).IsFalse();

        await File.WriteAllBytesAsync(Path.Join(dir, $"{FilePrefixes.Journal}000001{FileExtensions.Journal}"), [1], cancellationToken);

        _ = await Assert.That(LegacyVolume.HasDurableCacheJournalState(dir)).IsTrue();
    }

    /// <summary>A data directory that does not exist yet holds no journal state.</summary>
    [Test]
    public async Task JournalStateFalseForMissingDirectory()
    {
        using var dir = new TempDirectory("squirix-stamp-journal-missing");

        _ = await Assert.That(LegacyVolume.HasDurableCacheJournalState(Path.Join(dir, "absent"))).IsFalse();
    }

    /// <summary>Matching file extensions do not bypass positive numeric segment validation.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JournalStateRejectsInvalidNames(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-stamp-invalid-segments");
        _ = await Assert.That(LegacyVolume.HasDurableCacheJournalState(dir)).IsFalse();
        foreach (var index in new[] { string.Empty, "000000", "-1", "text", "2147483648" })
            await File.WriteAllBytesAsync(Path.Join(dir, $"{FilePrefixes.Journal}{index}{FileExtensions.Journal}"), [1], cancellationToken);

        _ = await Assert.That(LegacyVolume.HasDurableCacheJournalState(dir)).IsFalse();
        await File.WriteAllBytesAsync(Path.Join(dir, $"{FilePrefixes.Journal}2147483647{FileExtensions.Journal}"), [1], cancellationToken);
        _ = await Assert.That(LegacyVolume.HasDurableCacheJournalState(dir)).IsTrue();
    }
}
