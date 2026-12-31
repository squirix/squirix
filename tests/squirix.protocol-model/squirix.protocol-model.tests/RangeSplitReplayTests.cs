using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Replays the catalog and owner logs across split decisions before exercising the resulting children.</summary>
public sealed class RangeSplitReplayTests
{
    private static readonly Guid Catalog = RangeGeometryTrace.Catalog;
    private static readonly Guid Source = Id(10);
    private static readonly Guid Target = Id(11);
    private static readonly GeometrySpan Parent = new(Id(20), 0, RangeGeometryTrace.End / 2, Source, 1);
    private static readonly GeometrySpan Control = new(Id(21), Parent.End, RangeGeometryTrace.End, Target, 1);
    private static readonly GeometrySpan Left = Parent with { Id = Id(22), End = Parent.End / 2, Epoch = 2 };

    private static readonly GeometrySpan Right = Parent with { Id = Id(23), Start = Left.End, Epoch = 2 };

    private static readonly GeometryPlan Split = new(Id(30), GeometryAction.Split, Parent, null, Left, Right, 1, 1);

    /// <summary>Enumerates all schedules and replication factors from the base model.</summary>
    /// <returns>Matrix rows and voter counts.</returns>
    public static IEnumerable<(int Row, int Replicas)> Schedules() => ParallelHandoffScenarios.Schedules();

    /// <summary>Every interrupted owner or catalog prefix must recover the same indivisible authority.</summary>
    /// <param name="catalog">Whether the interruption affects the catalog log.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task InterruptEveryDurableEdge(bool catalog)
    {
        var group = catalog ? Catalog : Source;
        for (var edge = 1; edge <= 6; edge++)
        {
            var trace = new History();
            trace.Commit(group, edge);
            _ = await Assert.That(trace.Drained()).IsTrue();
        }

        foreach (var fenced in new[] { false, true })
            for (var edge = 1; edge <= (fenced ? 5 : 4); edge++)
            {
                var trace = new History();
                trace.Abort(fenced, group, edge);
                _ = await Assert.That(trace.Drained()).IsTrue();
            }
    }

    /// <summary>Only the selected child changes authority, even after an election between seal and publication.</summary>
    /// <param name="right">Whether the right child moves.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task MoveOneChildIndependently(bool right)
    {
        var trace = new History();
        trace.Commit();
        var cover = trace.ConfirmedCover();
        var child = cover[right ? 1 : 0];
        var sibling = cover[right ? 0 : 1];
        var moved = child with { Id = Id(40), Owner = Target, Epoch = child.Epoch + 1 };
        var move = new GeometryPlan(Id(41), GeometryAction.Move, child, null, moved, null, 1, 1);
        trace.Reject(GeometryStep.Reserve, Catalog, move with { Parent = child with { Epoch = Parent.Epoch } });
        trace.Reject(GeometryStep.Reserve, Catalog, move with { Parent = child with { Id = Parent.Id } });
        trace.Reject(GeometryStep.Reserve, Catalog, move with { Successor = moved with { Id = Parent.Id } });
        trace.Apply(GeometryStep.Reserve, Catalog, move);
        trace.Apply(GeometryStep.Fence, Source, move);
        trace.Serve(in sibling);
        trace.Apply(GeometryStep.Seal, Target, move);
        trace.Restart(Target);
        trace.Apply(GeometryStep.Decide, Catalog, move);
        trace.Reject(GeometryStep.Activate, Target, move with { Parent = sibling });
        trace.Apply(GeometryStep.Activate, Target, move);
        trace.Serve(in sibling);
        trace.Apply(GeometryStep.Publish, Catalog, move);
        trace.Apply(GeometryStep.Release, Source, move);
        trace.Apply(GeometryStep.Finish, Catalog, move);
        trace.Serve(in moved);
        trace.Serve(in sibling);
        trace.Serve(in Control);
        _ = await Assert.That(trace.CanServe(in child) || trace.CanServe(in Parent)).IsFalse();
        _ = await Assert.That(trace.Drained()).IsTrue();
    }

    /// <summary>Runs each guarded schedule and its negative control with fresh child identities.</summary>
    /// <param name="row">X matrix row.</param>
    /// <param name="replicas">Data group voter count.</param>
    [Test]
    [MethodDataSource(nameof(Schedules))]
    public async Task ReplayOnCommittedChildren(int row, int replicas)
    {
        var trace = new History();
        trace.Commit();
        var cover = trace.ConfirmedCover();
        var probe = new ParallelHandoff(replicas, geometry: cover);
        _ = await Assert.That(probe.Plan(0, 1).Batch.Parent).IsEqualTo(Left);
        _ = await Assert.That(probe.Plan(2, 1).Batch.Parent).IsEqualTo(Right);
        _ = await Assert.That(probe.Plan(4, 0).Batch.Parent).IsEqualTo(Control);
        _ = await Assert.That(ParallelHandoffScenarios.Replay(row, replicas, cover)).IsTrue();
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private sealed class History
    {
        private readonly List<RangeGeometryEvent> _accepted = [];
        private readonly Dictionary<Guid, ulong> _applied = new() { [Catalog] = 0, [Source] = 0, [Target] = 0 };
        private readonly Dictionary<Guid, ulong> _terms = new() { [Catalog] = 1, [Source] = 1, [Target] = 1 };
        private readonly RangeGeometryTrace _trace = new([Parent, Control]);

        internal void Abort(bool fenced, Guid failed, int cut)
        {
            Transition(GeometryStep.Reserve, Catalog, failed, cut, true, false);
            if (fenced)
                Transition(GeometryStep.Fence, Source, failed, cut, false, false);
            Reject(GeometryStep.Unfreeze, Source, Split);
            Transition(GeometryStep.Abort, Catalog, failed, cut, false, false);
            Reject(GeometryStep.Decide, Catalog, Split);
            Reject(GeometryStep.Unfreeze, Source, Split with { Attempt = Id(60) });
            Transition(GeometryStep.Unfreeze, Source, failed, cut, true, false);
            Transition(GeometryStep.Finish, Catalog, failed, cut, true, false);
            Reject(GeometryStep.Reserve, Catalog, Split with { Attempt = Id(61) });
            Serve(in Parent);
        }

        internal void Apply(GeometryStep step, Guid group, GeometryPlan plan)
        {
            Accept(Next(step, group, plan));
            var current = _applied[group];
            _applied[group] = current + 1;
        }

        internal bool CanServe(in GeometrySpan span) => _trace.CanServe(in span);

        internal void Commit(Guid failed = default, int cut = 0)
        {
            Check(true, false);
            Edge(GeometryStep.Reserve, Catalog, true, false);
            Reject(GeometryStep.Decide, Catalog, Split);
            Edge(GeometryStep.Fence, Source, false, false);
            Reject(GeometryStep.Activate, Source, Split);
            Reject(GeometryStep.Decide, Catalog, Split with { Right = Right with { Id = Id(50) } });
            Edge(GeometryStep.Decide, Catalog, false, false);
            Reject(GeometryStep.Abort, Catalog, Split);
            Reject(GeometryStep.Release, Source, Split);
            Edge(GeometryStep.Activate, Source, false, true);
            Edge(GeometryStep.Release, Source, false, true);
            Edge(GeometryStep.Finish, Catalog, false, true);
            Reject(
                GeometryStep.Reserve,
                Catalog,
                Split with
                {
                    Attempt = Id(51),
                    Successor = Left with { Id = Id(52) },
                    Right = Right with { Id = Id(53) },
                });
            return;

            void Edge(GeometryStep step, Guid group, bool parent, bool children)
            {
                Transition(step, group, failed, cut, parent, children);
            }
        }

        internal GeometrySpan[] ConfirmedCover()
        {
            Check(false, true);
            Serve(in Left);
            Serve(in Right);
            Serve(in Control);
            return Drained() ? [Left, Right, Control] : throw new InvalidOperationException("Split history has not drained.");
        }

        internal bool Drained() => RangeGeometryTrace.Replay([Parent, Control], _accepted, _accepted.Count, true);

        internal void Reject(GeometryStep step, Guid group, GeometryPlan plan) => Reject(Next(step, group, plan));

        internal void Restart(Guid group)
        {
            Accept(new RangeGeometryEvent(_accepted.Count + 1, GeometryStep.Crash, group, 1));
            if (group == Source && (CanServe(in Parent) || CanServe(in Left) || CanServe(in Right)))
                throw new InvalidOperationException("An offline owner served data.");
            var recover = new RangeGeometryEvent(_accepted.Count + 1, GeometryStep.Recover, group, 1, Term: _terms[group] + 1, Applied: _applied[group], Recoverable: true);
            Reject(recover with { Recoverable = false });
            Reject(recover with { Term = _terms[group] });
            if (recover.Applied > 0)
                Reject(recover with { Applied = recover.Applied - 1 });
            Accept(recover);
            var current = _terms[group];
            _terms[group] = current + 1;
        }

        internal void Serve(in GeometrySpan span) => Accept(
            new RangeGeometryEvent(_accepted.Count + 1, GeometryStep.Serve, span.Owner, 1, Authority: span, Term: _terms[span.Owner], Applied: _applied[span.Owner]));

        private void Accept(RangeGeometryEvent item)
        {
            if (!_trace.Observe(item))
                throw new InvalidOperationException($"Rejected {item.Step} at sequence {item.Sequence}.");
            _accepted.Add(item);
        }

        private void Check(bool parent, bool children)
        {
            if (CanServe(in Parent) != parent || CanServe(in Left) != children || CanServe(in Right) != children || !CanServe(in Control))
                throw new InvalidOperationException($"Unexpected split authority at sequence {_accepted.Count}.");
        }

        private RangeGeometryEvent Next(GeometryStep step, Guid group, GeometryPlan plan) => new(
            _accepted.Count + 1,
            step,
            group,
            1,
            plan,
            Term: _terms[group],
            Applied: _applied[group] + 1,
            Recoverable: step is GeometryStep.Activate or GeometryStep.Seal);

        private void Reject(RangeGeometryEvent item)
        {
            if (_trace.Observe(item))
                throw new InvalidOperationException($"Accepted invalid {item.Step} at sequence {item.Sequence}.");
        }

        private void Transition(GeometryStep step, Guid group, Guid failed, int cut, bool parent, bool children)
        {
            Apply(step, group, Split);
            Check(parent, children);
            if (_accepted.Count == cut)
            {
                Restart(failed);
                Check(parent, children);
            }
        }
    }
}
