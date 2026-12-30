using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Replication.RangeExpansionSetup;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Per-attempt revision fences and crash recovery for two independent catalog steps.</summary>
public sealed class RangeCatalogBatchTests
{
    /// <summary>Reservation and abort retain their own admission and quorum paths.</summary>
    [Test]
    public async Task ExcludesReservationAndAbort()
    {
        var state = Reservations(out var first, out _);
        var reserve = new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, first.Change);
        _ = await Assert.That(CatalogHandoffBatch.CanPair(state, reserve)).IsFalse();
        _ = await Assert.That(CatalogHandoffBatch.CanPair(state, reserve with { Action = RangeCatalogAction.Abort })).IsFalse();
        _ = await Assert.That(CatalogHandoffBatch.CanPair(state, first)).IsTrue();
    }

    /// <summary>Both replay boundaries are valid and a prefix cannot authorize the other attempt.</summary>
    /// <param name="reverse">Whether the second source finishes its quorum reads first.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReplaysOnlyTheCommittedPrefix(bool reverse)
    {
        var original = Reservations(out var first, out var second);
        if (reverse)
            (first, second) = (second, first);
        var projected = original;
        var left = CatalogHandoffBatch.Prepare(original, ref projected, first, 3)!;
        var right = CatalogHandoffBatch.Prepare(original, ref projected, second, 3)!;
        _ = await Assert.That(left.ExpectedRevision).IsEqualTo(original.Revision);
        _ = await Assert.That(right.ExpectedRevision).IsEqualTo(original.Revision + 1);
        var prefix = Apply(original, left);
        var one = RangeHandoffProof.Identity(original.ClusterId, first.Change!);
        var two = RangeHandoffProof.Identity(original.ClusterId, second.Change!);
        _ = await Assert.That(RangeHandoffProof.Find(prefix, one)!.Decision).IsEqualTo(prefix.Revision);
        _ = await Assert.That(RangeHandoffProof.Find(prefix, two)!.Decision).IsEqualTo(0UL);
        Reject(prefix, second);
        var complete = Apply(prefix, right);
        _ = await Assert.That(RangeHandoffProof.Find(complete, one)!.Decision).IsEqualTo(prefix.Revision);
        _ = await Assert.That(RangeHandoffProof.Find(complete, two)!.Decision).IsEqualTo(complete.Revision);
        _ = await Assert.That(RangeHandoffWorker.Pending(complete).Count).IsEqualTo(2);
    }

    /// <summary>Refusing stale, duplicate or dependent proposals consumes no index and cannot discard a valid partner.</summary>
    [Test]
    public async Task RefusalsDoNotAdvanceTheRun()
    {
        var state = Reservations(out var first, out var second);
        var projected = state;
        var stale = second with { ExpectedRevision = state.Revision - 1 };
        _ = await Assert.That(CatalogHandoffBatch.Prepare(state, ref projected, stale, 3)).IsNull();
        _ = await Assert.That(CatalogHandoffBatch.Prepare(state, ref projected, first, 3)).IsNotNull();
        var publish = new RangeCatalogCommand(
            RangeCatalogAction.Publish,
            state.Revision,
            first.Change,
            Decision: projected.Revision,
            Applied: new HandoffLogPosition(103, 4));
        _ = await Assert.That(CatalogHandoffBatch.Prepare(state, ref projected, publish, 3)).IsNull();
        _ = await Assert.That(CatalogHandoffBatch.Prepare(state, ref projected, first, 3)).IsNull();
        _ = await Assert.That(CatalogHandoffBatch.Prepare(state, ref projected, stale, 3)).IsNull();
        _ = await Assert.That(projected.Revision).IsEqualTo(state.Revision + 1);
        _ = await Assert.That(CatalogHandoffBatch.Prepare(state, ref projected, second, 3)).IsNotNull();
        _ = await Assert.That(projected.Revision).IsEqualTo(state.Revision + 2);
    }

    /// <summary>Joining wakes the gate owner before the deadline. An absent partner cannot block a subsequent run.</summary>
    [Test]
    public async Task PartnerWaitIsBounded()
    {
        var clock = new FakeTimeProvider();
        var window = TimeSpan.FromMilliseconds(10);
        var queue = new HandoffCommitQueue<int, int>();
        var first = queue.Join(1, 1).Batch!;
        var ready = queue.WaitForPartnerAsync(first, window, clock, CancellationToken.None);
        _ = await Assert.That(ready.IsCompleted).IsFalse();
        _ = await Assert.That(queue.Join(2, 1).Leads).IsFalse();
        await ready;
        queue.Detach(first);
        var next = queue.Join(3, 1).Batch!;
        var alone = queue.WaitForPartnerAsync(next, window, clock, CancellationToken.None);
        _ = await Assert.That(alone.IsCompleted).IsFalse();
        clock.Advance(window);
        await alone;
        _ = await Assert.That(first.Commands.Count).IsEqualTo(2);
        _ = await Assert.That(next.Commands.Count).IsEqualTo(1);
    }

    private static CatalogCheckpoint Reservations(out RangeCatalogCommand first, out RangeCatalogCommand second)
    {
        var state = ParallelPlan();
        var left = Combined(state);
        state = Apply(state, left);
        var right = Combined(state);
        state = Apply(state, right);
        first = Commit(left.Change!, 100);
        second = Commit(right.Change!, 200);
        return state;

        RangeCatalogCommand Commit(RangeChange change, ulong index)
        {
            return new RangeCatalogCommand(
                RangeCatalogAction.Commit,
                state.Revision,
                change,
                new HandoffLogPosition(index, 4),
                new HandoffLogPosition(index + 1, 4),
                new string('b', 64));
        }
    }
}
