using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks storage isolation during handoff fault injection.</summary>
public sealed class HandoffVolumeTests
{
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
                _ = NodeExceptionAssert.For<IOException>().ThrowsAny((root, nodes), static state => _ = HandoffVolume.ParkVolume(state.root, state.nodes, state.nodes[0].Uri));
        }

        await File.WriteAllTextAsync(journal, "journal-content", token);
        using var reader = File.OpenHandle(journal, FileMode.Open, FileAccess.Read, FileShare.Read | FileShare.Delete);
        var parked = HandoffVolume.ParkVolume(root, nodes, nodes[0].Uri);
        _ = await Assert.That(Directory.Exists(source)).IsFalse();
        _ = await Assert.That(File.Exists(Path.Join(parked, DataDirectoryLock.LockFileName))).IsTrue();
        var contents = await File.ReadAllTextAsync(Path.Join(parked, "data", "journal"), token);
        _ = await Assert.That(contents).IsEqualTo("journal-content");
    }
}
