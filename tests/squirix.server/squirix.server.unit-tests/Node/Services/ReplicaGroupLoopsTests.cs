using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks the lifetime of workers observing durable local group assignments.</summary>
public sealed class ReplicaGroupLoopsTests
{
    /// <summary>Cancels only the retired group, returns its log from no new lookup and keeps the sibling running.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RetiredGroupStopsOnlyItsWorker(CancellationToken token)
    {
        using var directory = new TempDirectory("replica-worker-retirement");
        using var host = CancellationTokenSource.CreateLinkedTokenSource(token);
        await using var registry = new ReplicaGroupRegistry(
            directory,
            ["first", "second"],
            3,
            new byte[] { 1 },
            1,
            NullLoggerFactory.Instance,
            new FollowerLogOptions { LocalNodeId = "n1", TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            ElectionClock = TimeProvider.System,
            ExplicitMetadataGenesis = true,
        };
        await registry.OpenAsync(token);
        await VerifyWorkerStopsAsync(registry, host, GroupStoragePaths.GetLogSlotPath(directory, "first", 0), token);
    }

    private static async Task RunLoopAsync(
        (TaskCompletionSource Started, TaskCompletionSource Ending, TaskCompletionSource Ended, TaskCompletionSource Release) signal,
        CancellationToken token)
    {
        signal.Started.SetResult();
        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, token);
        }
        finally
        {
            signal.Ending.SetResult();
            await signal.Release.Task;
            signal.Ended.SetResult();
        }
    }

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task VerifyWorkerStopsAsync(ReplicaGroupRegistry registry, CancellationTokenSource host, string wal, CancellationToken token)
    {
        var first = (Started: Signal(), Ending: Signal(), Ended: Signal(), Release: Signal());
        var second = (Started: Signal(), Ending: Signal(), Ended: Signal(), Release: Signal());
        second.Release.SetResult();
        var loops = ReplicaGroupLoops.RunDynamicAsync(
            registry,
            (group, stopping) => RunLoopAsync(string.Equals(group, "first", StringComparison.Ordinal) ? first : second, stopping),
            host);
        try
        {
            await Task.WhenAll(first.Started.Task, second.Started.Task).WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = NodeExceptionAssert.For<IOException>().Throws(
                wal,
                static path =>
                {
                    using var opened = File.OpenHandle(path, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
                });
            var retiring = registry.RetireCatalogGroupAsync("first", static (_, _) => Task.FromResult(true), token).AsTask();
            await first.Ending.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(retiring.IsCompleted).IsFalse();
            _ = await Assert.That((registry.TryGetLog("first", out _), registry.TryGetLog("second", out _))).IsEqualTo((false, true));
            _ = first.Release.TrySetResult();
            _ = await Assert.That(await retiring.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token)).IsTrue();
            _ = await Assert.That(first.Ended.Task.IsCompletedSuccessfully).IsTrue();
            _ = await Assert.That(await registry.RetireCatalogGroupAsync("first", static (_, _) => Task.FromResult(false), token)).IsTrue();
            using var exclusive = File.OpenHandle(wal, FileMode.Open, FileAccess.ReadWrite, FileShare.None);
            _ = await Assert.That(RandomAccess.GetLength(exclusive)).IsGreaterThanOrEqualTo(GroupLogSlots.HeaderSize);
            _ = await Assert.That(second.Ended.Task.IsCompleted).IsFalse();
            _ = await Assert.That(loops.IsCompleted).IsFalse();
        }
        finally
        {
            _ = first.Release.TrySetResult();
            await host.CancelAsync();
            await loops;
        }

        _ = await Assert.That(second.Ended.Task.IsCompletedSuccessfully).IsTrue();
    }
}
