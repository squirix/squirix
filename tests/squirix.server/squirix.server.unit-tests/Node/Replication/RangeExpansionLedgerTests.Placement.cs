using System;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

public sealed partial class RangeExpansionLedgerTests
{
    /// <summary>Checks that fourth group receives exactly one quarter.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task FourthGroupReceivesExactlyOneQuarter()
    {
        var original = Create(out var target).Ranges!.Routes;
        _ = await Assert.That(RangeExpansionPlan.TryCreate(original.AsSpan(), target.GroupId, out var moves)).IsTrue();
        _ = await Assert.That(RangeExpansionPlan.TryCreate(original.AsSpan(), target.GroupId, out var again)).IsTrue();
        _ = await Assert.That(moves.AsSpan().SequenceEqual(again.AsSpan())).IsTrue();
        _ = await Assert.That(moves.Length).IsEqualTo(3);
        var quarter = RangeBoundaryCodec.EndOfSpace / 4U;
        UInt128 received = 0;
        for (var i = 0; i < original.Length; i++)
        {
            var move = moves[i];
            _ = await Assert.That(move.Parent).IsEqualTo(original[i]);
            _ = await Assert.That(move.Target).IsEqualTo(target.GroupId);
            _ = await Assert.That((UInt128)move.Cut - move.Parent.Start).IsEqualTo(quarter);
            received += move.Parent.End - move.Cut;
        }

        _ = await Assert.That(received).IsEqualTo(quarter);
    }

    /// <summary>Checks that subsequent batch skips claimed ranges.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task SubsequentBatchSkipsClaimedRanges()
    {
        var initial = Create(out var target);
        var state = Apply(initial, new RangeCatalogCommand(RangeCatalogAction.Expand, initial.Revision, Group: target.GroupId));
        var split = Expansion(state).Split(state)!;
        var reserved = Apply(state, split);
        _ = await Assert.That(Expansion(reserved).Split(reserved)).IsNull();
        _ = await Assert.That(Expansion(reserved).Transfer(reserved)).IsNull();
        Reject(reserved, split with { ExpectedRevision = reserved.Revision });
        var ready = await CompleteAsync(state, split);
        var transfer = Expansion(ready).Transfer(ready)!;
        _ = await Assert.That(transfer.Parent).IsEqualTo(split.Change!.Successors[1]);
        var moved = transfer.Parent with { Id = Id(80), Owner = target.GroupId, Epoch = transfer.Parent.Epoch + 1 };
        var change = new RangeChange(
            transfer.Plan,
            transfer.Attempt,
            transfer.SourceConfiguration,
            transfer.TargetConfiguration,
            [transfer.Parent],
            [moved]);
        var released = await CompleteAsync(ready, new RangeCatalogCommand(RangeCatalogAction.Reserve, ready.Revision, change));
        _ = await Assert.That(Expansion(released).Split(released)!.Change!.Parents[0]).IsEqualTo(initial.Ranges!.Routes[1]);
        _ = await Assert.That(released.Ranges!.Routes[1]).IsEqualTo(moved);
    }

    /// <summary>Checks that balanced map does not churn.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task BalancedMapDoesNotChurn()
    {
        var state = Create(out _);
        foreach (var route in state.Ranges!.Routes)
        {
            _ = await Assert.That(RangeExpansionPlan.TryCreate(state.Ranges.Routes.AsSpan(), route.Owner, out var moves)).IsFalse();
            _ = await Assert.That(moves.IsEmpty).IsTrue();
            Reject(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: route.Owner));
        }
    }

    /// <summary>Checks that refuses pending for stale epoch.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RefusesPendingForStaleEpoch()
    {
        var initial = Create(out var target);
        var state = Apply(initial, new RangeCatalogCommand(RangeCatalogAction.Expand, initial.Revision, Group: target.GroupId));
        state = await CompleteAsync(state, Expansion(state).Split(state)!);
        var transfer = Expansion(state).Transfer(state)!;
        var stale = transfer.Parent with { Epoch = transfer.Parent.Epoch - 1 };
        var moved = stale with { Id = Id(80), Owner = target.GroupId, Epoch = stale.Epoch + 1 };
        var change = new RangeChange(
            transfer.Plan,
            transfer.Attempt,
            transfer.SourceConfiguration,
            transfer.TargetConfiguration,
            [stale],
            [moved]);
        Reject(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change));
        _ = await Assert.That(Expansion(state).Transfer(state)!.Parent).IsEqualTo(transfer.Parent);
    }
}
