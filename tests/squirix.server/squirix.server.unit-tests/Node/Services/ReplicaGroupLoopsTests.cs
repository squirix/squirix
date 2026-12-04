using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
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
        await VerifyWorkerStopsAsync(registry, host, token);
    }

    private static async Task VerifyWorkerStopsAsync(ReplicaGroupRegistry registry, CancellationTokenSource host, CancellationToken token)
    {
        var first = (Started: Signal(), Ended: Signal());
        var second = (Started: Signal(), Ended: Signal());
        var loops = ReplicaGroupLoops.RunDynamicAsync(registry, (group, stopping) => RunLoopAsync(string.Equals(group, "first", StringComparison.Ordinal) ? first : second, stopping), host);
        try
        {
            await Task.WhenAll(first.Started.Task, second.Started.Task).WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That(await registry.RetireCatalogGroupAsync("first")).IsTrue();
            await first.Ended.Task.WaitAsync(TimeSpan.FromSeconds(10), TimeProvider.System, token);
            _ = await Assert.That((registry.TryGetLog("first", out _), registry.TryGetLog("second", out _))).IsEqualTo((false, true));
            _ = await Assert.That(second.Ended.Task.IsCompleted).IsFalse();
            _ = await Assert.That(loops.IsCompleted).IsFalse();
        }
        finally
        {
            await host.CancelAsync();
            await loops;
        }

        _ = await Assert.That(second.Ended.Task.IsCompletedSuccessfully).IsTrue();
    }

    private static TaskCompletionSource Signal() => new(TaskCreationOptions.RunContinuationsAsynchronously);

    private static async Task RunLoopAsync((TaskCompletionSource Started, TaskCompletionSource Ended) signal, CancellationToken token)
    {
        signal.Started.SetResult();
        try
        {
            await Task.Delay(Timeout.InfiniteTimeSpan, TimeProvider.System, token);
        }
        finally
        {
            signal.Ended.SetResult();
        }
    }
}
