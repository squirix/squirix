using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Verifies the read-only compatibility boundary before any new writer is opened.</summary>
public sealed class RangeVolumeTests
{
    private static readonly Guid Cluster = new("00112233-4455-6677-8899-aabbccddeeff");

    /// <summary>A compatible restart preserves the exact UUID, marker and data.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReopensOnlyTheSameAgreement(CancellationToken token)
    {
        using var root = new TempDirectory("range-volume");
        using (var held = await RangeVolume.OpenAsync(root, Cluster, token))
        {
            await File.WriteAllBytesAsync(Path.Join(held.DataDirectory, "state"), new byte[] { 42 }, token);
            _ = await Assert.That(async () => await OpenAndCloseAsync(root, Cluster, token)).Throws<InvalidOperationException>();
        }

        var marker = Path.Join(root, RangeVolume.DescriptorName);
        var before = await File.ReadAllBytesAsync(marker, token);
        _ = await Assert.That(Convert.ToHexString(before)).IsEqualTo("5351523301010101030303030200112233445566778899AABBCCDDEEFF");
        _ = await Assert.That(async () => await OpenAndCloseAsync(root, Guid.NewGuid(), token)).Throws<InvalidDataException>();
        _ = await Assert.That(() => RangeVolume.AcquireLegacyLock(root).Dispose()).Throws<InvalidDataException>();
        using var reopened = await RangeVolume.OpenAsync(root, Cluster, token);
        _ = await Assert.That(before.AsSpan().SequenceEqual(File.ReadAllBytes(marker))).IsTrue();
        _ = await Assert.That(File.ReadAllBytes(Path.Join(reopened.DataDirectory, "state"))).IsEquivalentTo(new byte[] { 42 });
    }

    /// <summary>Every identity or version mismatch is rejected without creating even the lock file.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RejectsAlteredAndTruncatedDescriptorsBeforeLock(CancellationToken token)
    {
        using var root = new TempDirectory("range-altered");
        _ = Directory.CreateDirectory(Path.Join(root, RangeVolume.DataName));
        var marker = Path.Join(root, RangeVolume.DescriptorName);
        var reference = RangeVolume.Agreement(Cluster);
        for (int i = 0; i <= reference.Length; i++)
        {
            var bytes = i == reference.Length ? reference[..^1] : reference[..];
            if (i < bytes.Length)
                bytes[i] ^= 1;
            await File.WriteAllBytesAsync(marker, bytes, token);
            _ = await Assert.That(async () => await OpenAndCloseAsync(root, Cluster, token)).Throws<InvalidDataException>();
            _ = await Assert.That(bytes.AsSpan().SequenceEqual(File.ReadAllBytes(marker))).IsTrue();
            _ = await Assert.That(File.Exists(Path.Join(root, DataDirectoryLock.LockFileName))).IsFalse();
        }
    }

    /// <summary>Mixed and unmarked volumes are never initialized over existing data.</summary>
    /// <param name="mixed">Whether a matching marker is present alongside foreign data.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task PreservesForeignFiles(bool mixed, CancellationToken token)
    {
        using var root = new TempDirectory("range-foreign");
        var marker = Path.Join(root, RangeVolume.DescriptorName);
        if (mixed)
        {
            await File.WriteAllBytesAsync(marker, RangeVolume.Agreement(Cluster), token);
            _ = Directory.CreateDirectory(Path.Join(root, RangeVolume.DataName));
        }

        var foreign = Path.Join(root, CatalogGenesisStore.GenesisName);
        await File.WriteAllBytesAsync(foreign, new byte[] { 1, 2, 3 }, token);
        _ = await Assert.That(async () => await OpenAndCloseAsync(root, Cluster, token)).Throws<InvalidDataException>();
        _ = await Assert.That(File.ReadAllBytes(foreign).AsSpan().SequenceEqual(new byte[] { 1, 2, 3 })).IsTrue();
        _ = await Assert.That(File.Exists(marker)).IsEqualTo(mixed);
        _ = await Assert.That(Directory.GetFileSystemEntries(root).Length).IsEqualTo(mixed ? 3 : 1);
    }

    /// <summary>A durable initialization intent survives interruption before or after creating the empty subtree.</summary>
    /// <param name="created">Whether directory creation completed.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ResumesOnlyMatchingPendingInitialization(bool created, CancellationToken token)
    {
        using var root = new TempDirectory("range-pending");
        var pending = Path.Join(root, RangeVolume.PendingName);
        var bytes = RangeVolume.Agreement(Cluster);
        await File.WriteAllBytesAsync(pending, bytes, token);
        if (created)
            _ = Directory.CreateDirectory(Path.Join(root, RangeVolume.DataName));

        _ = await Assert.That(async () => await OpenAndCloseAsync(root, Guid.NewGuid(), token)).Throws<InvalidDataException>();
        _ = await Assert.That(File.Exists(Path.Join(root, DataDirectoryLock.LockFileName))).IsFalse();
        _ = await Assert.That(File.ReadAllBytes(pending).AsSpan().SequenceEqual(bytes)).IsTrue();
        using var reopened = await RangeVolume.OpenAsync(root, Cluster, token);
        _ = await Assert.That(Directory.Exists(reopened.DataDirectory)).IsTrue();
        _ = await Assert.That(File.Exists(pending)).IsFalse();
        _ = await Assert.That(File.ReadAllBytes(Path.Join(root, RangeVolume.DescriptorName)).AsSpan().SequenceEqual(bytes)).IsTrue();
    }

    /// <summary>An intent cannot legitimize pre-existing data or an ambiguous committed descriptor.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task PendingInitializationNeverAdoptsData(CancellationToken token)
    {
        using var root = new TempDirectory("range-incomplete");
        var data = Directory.CreateDirectory(Path.Join(root, RangeVolume.DataName));
        var key = Path.Join(data.FullName, "key");
        await File.WriteAllBytesAsync(key, new byte[] { 42 }, token);
        await File.WriteAllBytesAsync(Path.Join(root, RangeVolume.PendingName), RangeVolume.Agreement(Cluster), token);
        _ = await Assert.That(async () => await OpenAndCloseAsync(root, Cluster, token)).Throws<InvalidDataException>();
        await File.WriteAllBytesAsync(Path.Join(root, RangeVolume.DescriptorName), RangeVolume.Agreement(Cluster), token);
        _ = await Assert.That(async () => await OpenAndCloseAsync(root, Cluster, token)).Throws<InvalidDataException>();
        _ = await Assert.That(File.ReadAllBytes(key)).IsEquivalentTo(new byte[] { 42 });
        _ = await Assert.That(File.Exists(Path.Join(root, DataDirectoryLock.LockFileName))).IsFalse();
    }

    private static async Task OpenAndCloseAsync(string root, Guid cluster, CancellationToken token)
    {
        using var volume = await RangeVolume.OpenAsync(root, cluster, token);
    }
}
