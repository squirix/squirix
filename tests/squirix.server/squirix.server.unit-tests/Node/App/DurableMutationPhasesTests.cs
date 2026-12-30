using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.App;

/// <summary>Covers the optional callbacks after durable memory apply.</summary>
[Immutable]
public sealed class DurableMutationPhasesTests : IsolatedStorageTestBase
{
    private static readonly CacheKey Key = CacheKey.Default("a");

    /// <summary>A failed apply never runs the after-apply phase.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedApplySkipsAfterApply(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, cancellationToken);
        var log = new List<string>();

        _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(
            ExecuteAsync(journal, log, DurableMutationCondition<int>.Apply(), cancellationToken, true),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(string.Join(',', log)).IsEqualTo("append,apply");
    }

    /// <summary>A successful durable mutation runs after-apply.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task SuccessfulMutationRunsAfterApply(CancellationToken cancellationToken)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, cancellationToken);
        var log = new List<string>();

        _ = await ExecuteAsync(journal, log, DurableMutationCondition<int>.Apply(), cancellationToken);

        _ = await Assert.That(string.Join(',', log)).IsEqualTo("append,apply,afterApply");
    }

    /// <summary>Growth stays charged through apply and returns once on each terminal path.</summary>
    /// <param name="failPublish">Throw before handing the reservation to the WAL.</param>
    /// <param name="failApply">Throw after the WAL sync.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true, false)]
    [Arguments(false, true)]
    [Arguments(false, false)]
    public async Task GrowthLifetime(bool failPublish, bool failApply, CancellationToken token)
    {
        await using var journal = await StallableJournal.CreateAsync(Dir, false, token);
        var log = new List<string>();
        var growth = new JournalGrowth(bytes => log.Add(bytes == 32 ? "release" : "wrong charge"), 32);
        var task = ExecuteAsync(journal, log, DurableMutationCondition<int>.Apply(growth), token, failApply, failPublish);
        if (failPublish || failApply)
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(task, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        else
            _ = await task;

        var expected = failApply ? "append,apply,release" : "append,apply,afterApply,release";
        _ = await Assert.That(string.Join(',', log)).IsEqualTo(failPublish ? "append,release" : expected);
        _ = await Assert.That(journal.Journal.ReadyQueue.Outstanding).IsEqualTo(0);
    }

    private static Task<int> ExecuteAsync(
        StallableJournal journal,
        List<string> log,
        in DurableMutationCondition<int> condition,
        CancellationToken cancellationToken,
        bool fail = false,
        bool failPublish = false)
    {
        var executor = WalTestJournal.Executor(journal.Journal);
        return executor.ExecuteAsync(
            Key,
            static (s, _) => ValueTask.FromResult(s.Condition),
            new DurableMutationPipeline<(List<string> Log, bool Fail, bool FailPublish, DurableMutationCondition<int> Condition), int>(
                (log, fail, failPublish, condition),
                static (s, reservation) =>
                {
                    s.Log.Add("append");
                    if (s.FailPublish)
                        throw new InvalidOperationException("abort");

                    reservation.PublishPut(Key, JournalEntryPayloadKit.EncodePut("a"));
                },
                static (s, _) =>
                {
                    s.Log.Add("apply");
                    return s.Fail ? ValueTask.FromException<int>(new InvalidOperationException("apply failed")) : ValueTask.FromResult(1);
                },
                static (s, _) => s.Log.Add("afterApply")),
            cancellationToken).AsTask();
    }
}
