using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Replication;

/// <summary>Checks per-node limits and isolation with the production scheduler.</summary>
[Immutable]
public sealed class FollowerLogWriterTests : ServerUnitTestBase
{
    private static readonly TimeSpan Guard = TimeSpan.FromSeconds(5);

    /// <summary>Each blocked write starts a worker on admission up to the node limit, leaving other nodes independent.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task WorkersScaleOnDemandPerNode(CancellationToken cancellationToken)
    {
        using var writers = new FollowerLogWriters();
        _ = await Assert.That(writers.WorkerCount).IsEqualTo(0);
        using var release = new ManualResetEventSlim();
        var groups = new FollowerLogAckRegistry[256];
        var pending = new Task[groups.Length];
        var writes = new BlockedWrite[groups.Length];
        try
        {
            for (var i = 0; i < groups.Length; i++)
            {
                groups[i] = new FollowerLogAckRegistry(writers);
                writes[i] = new BlockedWrite(groups[i], release, cancellationToken);
                pending[i] = writes[i].RunTrackedAsync();
                _ = await Assert.That(writers.WorkerCount).IsEqualTo(Math.Min(i + 1, 16));
            }

            for (var i = 0; i < 16; i++)
                await writes[i].Entered.WaitAsync(Guard, TimeProvider.System, cancellationToken);

            _ = await Assert.That(writers.WorkerCount).IsEqualTo(16);
            _ = await Assert.That(writes[16].Entered.IsCompleted).IsFalse();
            groups[16].Dispose();
            _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(pending[16], Guard, TimeProvider.System, cancellationToken);
            using var other = new FollowerLogWriters();
            using var group = new FollowerLogAckRegistry(other);
            using var ready = new ManualResetEventSlim(true);
            var independent = new BlockedWrite(group, ready, cancellationToken);
            await independent.RunTrackedAsync().WaitAsync(Guard, TimeProvider.System, cancellationToken);
            _ = await Assert.That(other.WorkerCount).IsEqualTo(1);
            release.Set();
            pending[16] = Task.CompletedTask;
            await Task.WhenAll(pending).WaitAsync(Guard, TimeProvider.System, cancellationToken);
            _ = await Assert.That(writes[16].Entered.IsCompleted).IsFalse();
        }
        finally
        {
            release.Set();
            foreach (var registry in groups)
                registry?.Dispose();
        }
    }

    [Immutable]
    private sealed class BlockedWrite : FollowerLogDurable.TrackedDurableWorkBase
    {
        private readonly CancellationToken _cancellationToken;
        private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly ManualResetEventSlim _release;

        internal BlockedWrite(FollowerLogAckRegistry registry, ManualResetEventSlim release, CancellationToken cancellationToken)
            : base(registry)
        {
            _release = release;
            _cancellationToken = cancellationToken;
        }

        internal Task Entered => _entered.Task;

        protected override void Run()
        {
            _ = _entered.TrySetResult();
            _release.Wait(_cancellationToken);
        }
    }
}
