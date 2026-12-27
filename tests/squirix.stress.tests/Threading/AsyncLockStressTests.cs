using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Threading;
using Squirix.StressTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.StressTests.Threading;

/// <summary>Stresses cancellation and disposal while lock ownership changes.</summary>
[Explicit]
[Property(StressTrait.TraitName, StressTrait.TraitValue)]
public sealed class AsyncLockStressTests : ServerUnitTestBase
{
    private const int StressOperationsPerWorker = 40;
    private const int StressRounds = 150;
    private const int StressWorkers = 8;

    /// <summary>Concurrent lock, cancel and dispose interleavings keep exclusion and settle every waiter exactly once, with no lost wakeup.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LockCancelDisposeInterleavingsSettle(CancellationToken cancellationToken)
    {
        for (var round = 0; round < StressRounds; round++)
            await RunStressRoundAsync(round % 2 == 0, cancellationToken);
    }

    private static async Task RunStressRoundAsync(bool disposeMidway, CancellationToken cancellationToken)
    {
        var state = new StressState(new AsyncLock());
        using var cancellation = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        var workers = StartStressWorkers(state, cancellation.Token);

        await Task.Yield();
        await cancellation.CancelAsync();
        if (disposeMidway)
            state.Lock.Dispose();

        await Task.WhenAll(workers).WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        state.Lock.Dispose();

        _ = await Assert.That(state.Violations).IsEqualTo(0);
        _ = await Assert.That(state.CountSettled()).IsEqualTo(StressWorkers * StressOperationsPerWorker);
    }

    private static async Task RunStressWorkerAsync(StressState state, CancellationToken token)
    {
        for (var operation = 0; operation < StressOperationsPerWorker; operation++)
        {
            try
            {
                using var holder = await state.Lock.LockAsync(token).ConfigureAwait(false);
                state.Enter();
                await Task.Yield();
                state.Exit();
            }
            catch (Exception ex) when (ex is OperationCanceledException or ObjectDisposedException)
            {
                state.Refuse();
            }
        }
    }

    private static Task[] StartStressWorkers(StressState state, CancellationToken cancelableToken)
    {
        var workers = new Task[StressWorkers];
        for (var worker = 0; worker < workers.Length; worker++)
            workers[worker] = RunStressWorkerAsync(state, worker % 2 == 0 ? cancelableToken : CancellationToken.None);

        return workers;
    }

    private sealed class StressState
    {
        private int _acquired;
        private int _inside;
        private int _refused;
        private int _violations;

        internal StressState(AsyncLock asyncLock)
        {
            Lock = asyncLock;
        }

        internal AsyncLock Lock { get; }

        internal int Violations => Volatile.Read(ref _violations);

        internal int CountSettled() => Volatile.Read(ref _acquired) + Volatile.Read(ref _refused);

        internal void Enter()
        {
            if (Interlocked.Increment(ref _inside) != 1)
                _ = Interlocked.Increment(ref _violations);
        }

        internal void Exit()
        {
            _ = Interlocked.Decrement(ref _inside);
            _ = Interlocked.Increment(ref _acquired);
        }

        internal void Refuse() => _ = Interlocked.Increment(ref _refused);
    }
}
