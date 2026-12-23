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
    private static readonly Guid Cluster = new(0x00112233, 0x4455, 0x6677, 0x88, 0x99, 0xaa, 0xbb, 0xcc, 0xdd, 0xee, 0xff);

    /// <summary>A compatible restart preserves the exact UUID, marker and data.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReopensOnlyTheSameAgreement(CancellationToken token)
    {
        using var root = new TempDirectory("range-volume");
        using (var held = await RangeVolume.OpenAsync(root, Cluster, token))
        {
            await File.WriteAllBytesAsync(Path.Join(held.DataDirectory, "state"), [42], token);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(OpenAndCloseAsync(root, Cluster, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        }

        var marker = Path.Join(root, RangeVolume.DescriptorName);
        var before = await File.ReadAllBytesAsync(marker, token);
        _ = await Assert.That(Convert.ToHexString(before)).IsEqualTo("5351523301010101030303030200112233445566778899AABBCCDDEEFF");
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(OpenAndCloseAsync(root, Guid.NewGuid(), token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(root, static item => RangeVolume.AcquireLegacyLock(item).Dispose());
        using var reopened = await RangeVolume.OpenAsync(root, Cluster, token);
        _ = await Assert.That((await File.ReadAllBytesAsync(marker, token)).AsSpan().SequenceEqual(before)).IsTrue();
        _ = await Assert.That((await File.ReadAllBytesAsync(Path.Join(reopened.DataDirectory, "state"), token)).AsSpan().SequenceEqual<byte>([42])).IsTrue();
    }

    /// <summary>Every identity or version mismatch is rejected without creating even the lock file.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task RejectsDamagedDescriptorsBeforeLock(CancellationToken token)
    {
        using var root = new TempDirectory("range-altered");
        _ = Directory.CreateDirectory(Path.Join(root, RangeVolume.DataName));
        var marker = Path.Join(root, RangeVolume.DescriptorName);
        var reference = RangeVolume.Agreement(Cluster);
        for (var i = 0; i <= reference.Length; i++)
        {
            var bytes = i == reference.Length ? reference[..^1] : reference[..];
            if (i < bytes.Length)
                bytes[i] ^= 1;
            await File.WriteAllBytesAsync(marker, bytes, token);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(OpenAndCloseAsync(root, Cluster, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((await File.ReadAllBytesAsync(marker, token)).AsSpan().SequenceEqual(bytes)).IsTrue();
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
        await File.WriteAllBytesAsync(foreign, [1, 2, 3], token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(OpenAndCloseAsync(root, Cluster, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That((await File.ReadAllBytesAsync(foreign, token)).AsSpan().SequenceEqual<byte>([1, 2, 3])).IsTrue();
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

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(OpenAndCloseAsync(root, Guid.NewGuid(), token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(File.Exists(Path.Join(root, DataDirectoryLock.LockFileName))).IsFalse();
        _ = await Assert.That((await File.ReadAllBytesAsync(pending, token)).AsSpan().SequenceEqual(bytes)).IsTrue();
        using var reopened = await RangeVolume.OpenAsync(root, Cluster, token);
        _ = await Assert.That(Directory.Exists(reopened.DataDirectory)).IsTrue();
        _ = await Assert.That(File.Exists(pending)).IsFalse();
        _ = await Assert.That((await File.ReadAllBytesAsync(Path.Join(root, RangeVolume.DescriptorName), token)).AsSpan().SequenceEqual(bytes)).IsTrue();
    }

    /// <summary>An intent cannot legitimize pre-existing data or an ambiguous committed descriptor.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task PendingInitializationNeverAdoptsData(CancellationToken token)
    {
        using var root = new TempDirectory("range-incomplete");
        var data = Directory.CreateDirectory(Path.Join(root, RangeVolume.DataName));
        var key = Path.Join(data.FullName, "key");
        await File.WriteAllBytesAsync(key, [42], token);
        await File.WriteAllBytesAsync(Path.Join(root, RangeVolume.PendingName), RangeVolume.Agreement(Cluster), token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(OpenAndCloseAsync(root, Cluster, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        await File.WriteAllBytesAsync(Path.Join(root, RangeVolume.DescriptorName), RangeVolume.Agreement(Cluster), token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(OpenAndCloseAsync(root, Cluster, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That((await File.ReadAllBytesAsync(key, token)).AsSpan().SequenceEqual<byte>([42])).IsTrue();
        _ = await Assert.That(File.Exists(Path.Join(root, DataDirectoryLock.LockFileName))).IsFalse();
    }

    private static async Task OpenAndCloseAsync(string root, Guid cluster, CancellationToken token)
    {
        using var volume = await RangeVolume.OpenAsync(root, cluster, token);
    }
}
