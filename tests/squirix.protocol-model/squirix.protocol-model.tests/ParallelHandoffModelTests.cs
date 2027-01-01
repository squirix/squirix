using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.ProtocolModel.Tests.ParallelHandoffScenarios;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Exercises the parallel rebalance matrix with repeatable schedules and one removed guard at a time.</summary>
public sealed partial class ParallelHandoffModelTests
{
    /// <summary>Provides the shared model schedules.</summary>
    public static IEnumerable<(int Row, int Replicas)> Schedules() => ParallelHandoffScenarios.Schedules();

    /// <summary>A continuation must name the exact predecessor, including the namespace and key at a shared hash.</summary>
    /// <param name="replicas">The number of voters.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task ClaimAndSealBindTheExactLineageAndCursor(int replicas)
    {
        var geometry = ParallelHandoff.BaseRanges();
        var old = new ParallelHandoff(replicas, geometry: geometry).Plan(0, 1);
        geometry[0] = geometry[0] with { Id = new Guid(91, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0) };
        var m = new ParallelHandoff(replicas, geometry: geometry);
        _ = await Assert.That(m.Placement.Claim(old)).IsFalse();
        var skipped = m.Plan(1, 1);
        _ = await Assert.That(m.Placement.Claim(skipped)).IsFalse();
        var first = m.Plan(0, 1);
        Require(first.Batch.Through != null);
        var cursor = first.Batch.Through.GetValueOrDefault();
        var variants = new[]
        {
            first.Batch with { Parent = old.Batch.Parent },
            first.Batch with { Through = cursor with { Cache = "other" } },
            first.Batch with { Through = cursor with { Key = cursor.Key + "!" } },
        };
        foreach (var batch in variants)
        {
            var stale = new ParallelHandoff.Move(first.Key, first.Source, first.Target, first.Epoch, first.Id, batch);
            _ = await Assert.That(m.Placement.Claim(stale)).IsFalse();
        }

        Require(m.Placement.Claim(first) && m.Transfers.Freeze(first) && m.Transfers.Seal(first));
        Require(first.Seal != null);
        var seal = first.Seal;
        m.Catalog.Failover();
        foreach (var batch in variants)
            _ = await Assert.That(m.Transfers.Decide(first, seal with { Batch = batch })).IsFalse();
        Complete(m, first);
        _ = await Assert.That(m.Placement.Claim(skipped)).IsFalse();
        _ = await Assert.That(m.Placement.Claim(m.Plan(1, 2))).IsFalse();
        var tail = Freeze(m, 1);
        _ = await Assert.That(tail.Batch.After == cursor && tail.Batch.Through == null).IsTrue();
        Complete(m, tail);
        var published = m.Plan(0, 0).Batch.Parent;
        _ = await Assert.That(m.RangeRoutable(0) && m.Owner(0) == 1 && m.Owner(1) == 1).IsTrue();
        _ = await Assert.That(published.Id != geometry[0].Id && published.Epoch == geometry[0].Epoch + 1).IsTrue();
    }

    /// <summary>The guarded schedule succeeds and the same schedule detects a missing guard.</summary>
    /// <param name="row">The X matrix row number.</param>
    /// <param name="replicas">The number of voters.</param>
    [Test]
    [MethodDataSource(nameof(Schedules))]
    public async Task ParallelTransferPreservesSafety(int row, int replicas) => _ = await Assert.That(Replay(row, replicas, ParallelHandoff.BaseRanges())).IsTrue();
}
