using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

/// <summary>A merge consumes two exact lineages and never reopens just one parent.</summary>
public sealed class RangeMergeReplayTests
{
    private static readonly Guid Owner = Id(10);
    private static readonly Guid Target = Id(11);
    private static readonly Guid Catalog = RangeGeometryTrace.Catalog;
    private static readonly GeometrySpan Left = new(Id(20), 0, 1UL << 61, Owner, 3);
    private static readonly GeometrySpan Right = new(Id(21), Left.End, 1UL << 62, Owner, 5);
    private static readonly GeometrySpan Neighbor = new(Id(22), Right.End, 1UL << 63, Owner, 2);
    private static readonly GeometrySpan Control = new(Id(23), Neighbor.End, RangeGeometryTrace.End, Target, 1);

    private static readonly GeometrySpan Merged = new(Id(24), Left.Start, Right.End, Owner, 6);

    private static readonly GeometryPlan Plan = new(Id(25), GeometryAction.Merge, Left, Right, Merged, null, 1, 1);

    /// <summary>Enumerates every row with its original negative control at both replication factors.</summary>
    /// <returns>Matrix row and data voter count.</returns>
    public static IEnumerable<(int Row, int Replicas)> Schedules() => ParallelHandoffScenarios.Schedules();

    /// <summary>Interrupt each durable commit and abort edge, including simultaneous catalog and owner loss.</summary>
    /// <param name="failures">Bit mask for owner, catalog and stationary target elections.</param>
    [Test]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(4)]
    [Arguments(7)]
    public async Task RecoverEveryMergeEdge(int failures)
    {
        GeometryStep[][] paths =
        [
            Commit(),
            [GeometryStep.Reserve, GeometryStep.Abort, GeometryStep.Unfreeze, GeometryStep.Finish],
            [GeometryStep.Reserve, GeometryStep.Fence, GeometryStep.Abort, GeometryStep.Unfreeze, GeometryStep.Finish],
        ];
        var count = 0;
        foreach (var path in paths)
            for (var cut = 1; cut <= path.Length; cut++)
            {
                Replay(path, cut, failures);
                count++;
            }

        _ = await Assert.That(count).IsEqualTo(15);
    }

    /// <summary>Stale geometry, configuration and a mixed-owner union cannot consume a reservation.</summary>
    [Test]
    public async Task RejectUnprovenMerge()
    {
        var trace = new RangeGeometryTrace([Left, Right, Neighbor, Control]);
        var reserve = new RangeGeometryEvent(1, GeometryStep.Reserve, Catalog, 1, Plan, Term: 1, Applied: 1);
        foreach (var change in new[]
                 {
                     Plan with { Neighbor = Neighbor, Successor = Merged with { End = Neighbor.End } },
                     Plan with { Neighbor = Left },
                     Plan with { Neighbor = Right with { Epoch = Right.Epoch - 1 } },
                     Plan with { Successor = Merged with { Epoch = Right.Epoch } },
                     Plan with { Successor = Merged with { Id = Right.Id } },
                     Plan with { SourceConfiguration = 2 },
                     Plan with { TargetConfiguration = 2 },
                 })
            _ = await Assert.That(trace.Observe(reserve with { Plan = change })).IsFalse();

        var foreign = Right with { Owner = Target };
        var other = new RangeGeometryTrace([Left, foreign, Neighbor, Control]);
        _ = await Assert.That(other.Observe(reserve with { Plan = Plan with { Neighbor = foreign } })).IsFalse();
        _ = await Assert.That(trace.Observe(reserve)).IsTrue();
        var overlap = new GeometryPlan(Id(30), GeometryAction.Move, Right, null, Right with { Owner = Target, Id = Id(31), Epoch = 7 }, null, 1, 1);
        _ = await Assert.That(trace.Observe(reserve with { Sequence = 2, Applied = 2, Plan = overlap })).IsFalse();
    }

    /// <summary>Exercise the actual merged generation in the first of two independent handoffs.</summary>
    /// <param name="row">X matrix row.</param>
    /// <param name="replicas">Data voter count.</param>
    [Test]
    [MethodDataSource(nameof(Schedules))]
    public async Task ReplayOnMergedRange(int row, int replicas)
    {
        Replay(Commit(), 0, 0);
        GeometrySpan[] cover = [Merged, Neighbor, Control];
        var probe = new ParallelHandoff(replicas, geometry: cover);
        _ = await Assert.That(probe.Plan(0, 1).Batch.Parent).IsEqualTo(Merged);
        _ = await Assert.That(probe.Plan(2, 1).Batch.Parent).IsEqualTo(Neighbor);
        _ = await Assert.That(ParallelHandoffScenarios.Replay(row, replicas, cover)).IsTrue();
    }

    private static Guid ActingGroup(GeometryStep step) => step is GeometryStep.Fence or GeometryStep.Activate or GeometryStep.Release or GeometryStep.Unfreeze ? Owner : Catalog;

    private static void Check(RangeGeometryTrace trace, GeometryStep step, bool abort, int cut)
    {
        var parents = step is GeometryStep.Reserve or GeometryStep.Unfreeze || (abort && step == GeometryStep.Finish);
        var merged = !abort && step is GeometryStep.Activate or GeometryStep.Release or GeometryStep.Finish;
        if (trace.CanServe(in Left) != parents || trace.CanServe(in Right) != parents || trace.CanServe(in Merged) != merged || !trace.CanServe(in Neighbor) ||
            !trace.CanServe(in Control))
            throw new InvalidOperationException($"Unexpected authority after {step} at cut {cut}.");
    }

    private static GeometryStep[] Commit() =>
    [
        GeometryStep.Reserve, GeometryStep.Fence, GeometryStep.Decide,
        GeometryStep.Activate, GeometryStep.Release, GeometryStep.Finish,
    ];

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static void Recover(
        RangeGeometryTrace trace,
        List<RangeGeometryEvent> events,
        int failures,
        Dictionary<Guid, ulong> term,
        Dictionary<Guid, ulong> applied,
        Action<RangeGeometryEvent> accept,
        Action<RangeGeometryEvent> reject)
    {
        var offline = new List<Guid>();
        if ((failures & 1) != 0)
            offline.Add(Owner);
        if ((failures & 2) != 0)
            offline.Add(Catalog);
        if ((failures & 4) != 0)
            offline.Add(Target);
        foreach (var id in CollectionsMarshal.AsSpan(offline))
            accept(new RangeGeometryEvent(events.Count + 1, GeometryStep.Crash, id, 1));
        if (offline.Contains(Owner) && (trace.CanServe(in Left) || trace.CanServe(in Right) || trace.CanServe(in Merged)))
            throw new InvalidOperationException("An offline owner retained authority.");
        foreach (var id in CollectionsMarshal.AsSpan(offline))
        {
            var recovery = new RangeGeometryEvent(events.Count + 1, GeometryStep.Recover, id, 1, Term: ++term[id], Applied: applied[id], Recoverable: true);
            reject(recovery with { Recoverable = false });
            if (applied[id] > 0)
                reject(recovery with { Applied = applied[id] - 1 });
            accept(recovery);
        }
    }

    private static void Replay(GeometryStep[] path, int cut, int failures)
    {
        GeometrySpan[] initial = [Left, Right, Neighbor, Control];
        var trace = new RangeGeometryTrace(initial);
        var events = new List<RangeGeometryEvent>();
        var term = new Dictionary<Guid, ulong> { [Owner] = 1, [Catalog] = 1, [Target] = 1 };
        var applied = new Dictionary<Guid, ulong> { [Owner] = 0, [Catalog] = 0, [Target] = 0 };
        var abort = Array.IndexOf(path, GeometryStep.Abort) >= 0;
        var opposite = abort ? GeometryStep.Decide : GeometryStep.Abort;
        for (var i = 0; i < path.Length; i++)
        {
            var step = path[i];
            var group = ActingGroup(step);
            Accept(new RangeGeometryEvent(events.Count + 1, step, group, 1, Plan, Term: term[group], Applied: ++applied[group], Recoverable: step == GeometryStep.Activate));
            Check(trace, step, abort, cut);
            if (i + 1 == cut)
            {
                Recover(trace, events, failures, term, applied, Accept, Reject);
                Check(trace, step, abort, cut);
            }

            if (step is GeometryStep.Decide or GeometryStep.Abort)
                Reject(new RangeGeometryEvent(events.Count + 1, opposite, Catalog, 1, Plan, Term: term[Catalog], Applied: applied[Catalog] + 1));
        }

        Reject(new RangeGeometryEvent(events.Count + 1, GeometryStep.Release, Owner, 1, Plan, Term: term[Owner], Applied: applied[Owner] + 1));
        Reject(new RangeGeometryEvent(events.Count + 1, GeometryStep.Fence, Owner, 1, Plan, Term: term[Owner], Applied: applied[Owner] + 1));
        foreach (var span in ServingRanges(abort))
            Accept(new RangeGeometryEvent(events.Count + 1, GeometryStep.Serve, Owner, 1, Authority: span, Term: term[Owner], Applied: applied[Owner]));
        if (!RangeGeometryTrace.Replay(initial, events, events.Count, true))
            throw new InvalidOperationException("Merged history did not drain.");
        return;

        void Accept(RangeGeometryEvent item)
        {
            if (!trace.Observe(item))
                throw new InvalidOperationException($"Rejected {item.Step} at cut {cut}.");
            events.Add(item);
        }

        void Reject(RangeGeometryEvent item)
        {
            if (trace.Observe(item))
                throw new InvalidOperationException($"Accepted stale {item.Step} at cut {cut}.");
        }
    }

    private static GeometrySpan[] ServingRanges(bool abort) => abort ? [Left, Right] : [Merged];
}
