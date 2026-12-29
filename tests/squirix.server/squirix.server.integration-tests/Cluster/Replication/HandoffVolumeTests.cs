using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.Utils;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks storage isolation during handoff fault injection.</summary>
public sealed class HandoffVolumeTests
{
    private static readonly TimeSpan FailureBudget = TimeSpan.FromSeconds(5);

    /// <summary>A temporary Windows reader delays exclusive access without skipping or double-flipping either slot.</summary>
    /// <param name="holdVolume">Hold the volume lock instead of the second journal slot.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [RunOn(OS.Windows)]
    [Arguments(false)]
    [Arguments(true)]
    public async Task JournalOpensBothSlotsBeforeDamage(bool holdVolume, CancellationToken token)
    {
        using var root = TempDirectory.CreateShortPath();
        var cluster = Guid.NewGuid();
        var (first, second) = await SeedSlotsAsync(root, cluster, token);
        using var holder = File.OpenHandle(holdVolume ? Path.Join(root, DataDirectoryLock.LockFileName) : second);
        var damage = HandoffVolume.DamageParkedJournalAsync(root, cluster, "group", token);
        var waited = !damage.IsCompleted;
        holder.Dispose();
        await damage;
        _ = await Assert.That(waited).IsTrue();
        _ = await Assert.That((await File.ReadAllBytesAsync(first, token)).AsSpan().SequenceEqual(ReadOnlyMemory<byte>.Of(254, 3).Span)).IsTrue();
        _ = await Assert.That((await File.ReadAllBytesAsync(second, token)).AsSpan().SequenceEqual(ReadOnlyMemory<byte>.Of(253, 4).Span)).IsTrue();
    }

    /// <summary>A persistent holder is identified and neither slot is modified.</summary>
    /// <param name="holdVolume">Hold the volume lock instead of the second journal slot.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [RunOn(OS.Windows)]
    [Arguments(false)]
    [Arguments(true)]
    public async Task JournalReportsPersistentHolder(bool holdVolume, CancellationToken token)
    {
        using var root = TempDirectory.CreateShortPath();
        var cluster = Guid.NewGuid();
        var (first, second) = await SeedSlotsAsync(root, cluster, token);
        var path = holdVolume ? Path.Join(root, DataDirectoryLock.LockFileName) : second;
        using var holder = File.OpenHandle(path);
        var damage = HandoffVolume.DamageParkedJournalAsync(root, cluster, "group", token);
        var error = await NodeAsyncAssert.ThrowsAsync<IOException>(damage, FailureBudget, TimeProvider.System, token);
        _ = await Assert.That(error.Message).Contains(path).And.Contains($"pid {Environment.ProcessId}");
        _ = await Assert.That(error.InnerException).IsTypeOf<IOException>();
        holder.Dispose();
        _ = await Assert.That((await File.ReadAllBytesAsync(first, token)).AsSpan().SequenceEqual(ReadOnlyMemory<byte>.Of(1, 3).Span)).IsTrue();
        _ = await Assert.That((await File.ReadAllBytesAsync(second, token)).AsSpan().SequenceEqual(ReadOnlyMemory<byte>.Of(2, 4).Span)).IsTrue();
    }

    /// <summary>Parking refuses a live volume and preserves nested files even with a rename-compatible reader.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ParkVolumePreservesOpenJournal(CancellationToken token)
    {
        using var root = TempDirectory.CreateShortPath();
        ClusterNode[] nodes = [new("n1", new Uri("https://127.0.0.1:12345"))];
        var source = Path.Join(root, nodes[0].NodeId);
        var journal = Path.Join(source, "data", "journal");
        _ = Directory.CreateDirectory(Path.Join(source, "data"));
        using (var owner = DataDirectoryLock.Acquire(source))
        {
            if (owner.IsEnforced)
                _ = await NodeAsyncAssert.ThrowsAnyAsync<IOException>(HandoffVolume.ParkVolumeAsync(root, nodes, nodes[0].Uri, token), FailureBudget, TimeProvider.System, token);
        }

        await File.WriteAllTextAsync(journal, "journal-content", token);
        using var reader = File.OpenHandle(journal, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete);
        var parked = await HandoffVolume.ParkVolumeAsync(root, nodes, nodes[0].Uri, token);
        _ = await Assert.That(Directory.Exists(source)).IsFalse();
        _ = await Assert.That(File.Exists(Path.Join(parked, DataDirectoryLock.LockFileName))).IsTrue();
        var contents = await File.ReadAllTextAsync(Path.Join(parked, "data", "journal"), token);
        _ = await Assert.That(contents).IsEqualTo("journal-content");
    }

    /// <summary>A persistent sharing violation identifies the exact nested file and its holder after bounded retries.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [RunOn(OS.Windows)]
    public async Task ParkVolumeReportsLockedFile(CancellationToken token)
    {
        using var root = TempDirectory.CreateShortPath();
        ClusterNode[] nodes = [new("n1", new Uri("https://127.0.0.1:12345"))];
        var source = Path.Join(root, nodes[0].NodeId);
        _ = Directory.CreateDirectory(Path.Join(source, "range-data"));
        await File.WriteAllTextAsync(Path.Join(source, DataDirectoryLock.LockFileName), string.Empty, token);
        var path = Path.Join(source, "range-data", "journal");
        await File.WriteAllTextAsync(path, "held", token);
        using var holder = File.OpenHandle(path);
        var failure = await NodeAsyncAssert.ThrowsAnyAsync<IOException>(HandoffVolume.ParkVolumeAsync(root, nodes, nodes[0].Uri, token), FailureBudget, TimeProvider.System, token);
        _ = await Assert.That(failure.Message).Contains(path);
        _ = await Assert.That(failure.Message).Contains($"pid {Environment.ProcessId}");
        _ = await Assert.That(failure.Message).Contains($"after {FileEx.PublishAttempts} attempts").And.Contains("0x80070020");
        _ = await Assert.That(failure.Message).Contains("First holders:").And.Contains("Last holders:");
        _ = await Assert.That(failure.InnerException).IsTypeOf<IOException>();
        _ = await Assert.That(File.Exists(path)).IsTrue();
        _ = await Assert.That(File.Exists(Path.Join(source, DataDirectoryLock.LockFileName))).IsTrue();
    }

    /// <summary>Parking retains exclusive ownership while a temporary reader blocks the manifest rename.</summary>
    /// <param name="cancel">Cancel during the sharing retry instead of releasing the reader.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [RunOn(OS.Windows)]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ParkVolumeWaitsForManifest(bool cancel, CancellationToken token)
    {
        using var root = TempDirectory.CreateShortPath();
        ClusterNode[] nodes = [new("n1", new Uri("https://127.0.0.1:12345"))];
        var source = Path.Join(root, nodes[0].NodeId);
        _ = Directory.CreateDirectory(Path.Join(source, "range-data"));
        await File.WriteAllTextAsync(Path.Join(source, DataDirectoryLock.LockFileName), string.Empty, token);
        var manifest = Path.Join(source, "range-data", "man-current");
        await File.WriteAllTextAsync(manifest, "original", token);
        using var holder = File.OpenHandle(manifest);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var parking = HandoffVolume.ParkVolumeAsync(root, nodes, nodes[0].Uri, stop.Token);
        var waited = !parking.IsCompleted;
        _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(source, static path => DataDirectoryLock.Acquire(path).Dispose());
        if (cancel)
        {
            await stop.CancelAsync();
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(parking, FailureBudget, TimeProvider.System, token);
            _ = await Assert.That(File.Exists(manifest)).IsTrue();
            using var owner = DataDirectoryLock.Acquire(source);
            _ = await Assert.That(owner.IsEnforced).IsTrue();
            return;
        }

        holder.Dispose();
        var parked = await parking.WaitAsync(FailureBudget, TimeProvider.System, token);
        _ = await Assert.That(waited).IsTrue();
        _ = await Assert.That(Directory.Exists(source)).IsFalse();
        _ = await Assert.That(File.Exists(Path.Join(parked, DataDirectoryLock.LockFileName))).IsTrue();
        _ = await Assert.That(await File.ReadAllTextAsync(Path.Join(parked, "range-data", "man-current"), token)).IsEqualTo("original");
    }

    private static async Task<(string First, string Second)> SeedSlotsAsync(string root, Guid cluster, CancellationToken token)
    {
        using var volume = await RangeVolume.OpenAsync(root, cluster, token);
        var first = GroupStoragePaths.GetLogSlotPath(volume.DataDirectory, "group", 0);
        var second = GroupStoragePaths.GetLogSlotPath(volume.DataDirectory, "group", 1);
        _ = Directory.CreateDirectory(Path.GetDirectoryName(first)!);
        await File.WriteAllBytesAsync(first, ReadOnlyMemory<byte>.Of(1, 3), token);
        await File.WriteAllBytesAsync(second, ReadOnlyMemory<byte>.Of(2, 4), token);
        return (first, second);
    }
}
