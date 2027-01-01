using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Exercises the catalog boundary independently of production placement code.</summary>
public sealed class RangeGeometryTraceTests
{
    private static readonly Guid Source = Id(1);
    private static readonly Guid Target = Id(2);
    private static readonly Guid Catalog = RangeGeometryTrace.Catalog;
    private static readonly GeometrySpan Whole = new(Id(3), 0, RangeGeometryTrace.End, Source, 1);
    private static readonly GeometrySpan Moved = Whole with { Id = Id(4), Owner = Target, Epoch = 2 };
    private static readonly GeometryPlan Move = new(Id(5), GeometryAction.Move, Whole, null, Moved, null, 1, 1);

    /// <summary>Only a terminal abort followed by matching source application permits reuse.</summary>
    [Test]
    public async Task AbortAndRetireCheckGeneration()
    {
        var trace = new RangeGeometryTrace([Whole]);
        var events = Transfer();
        for (var i = 0; i < 5; i++)
            _ = await Assert.That(trace.Observe(events[i])).IsTrue();

        _ = await Assert.That(trace.Observe(events[5] with { Step = GeometryStep.Abort })).IsTrue();
        _ = await Assert.That(trace.CanServe(in Whole)).IsFalse();
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(7, GeometryStep.Unfreeze, Source, 1, Move, Term: 1, Applied: 2))).IsTrue();
        _ = await Assert.That(trace.CanServe(in Whole)).IsTrue();
        _ = await Assert.That(trace.Observe(events[2] with { Sequence = 8, Applied = 3 })).IsFalse();
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(8, GeometryStep.Finish, Catalog, 1, Move, Term: 1, Applied: 5))).IsTrue();
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(9, GeometryStep.Retire, Target, 1, CatalogTerm: 1, CatalogIndex: 6))).IsTrue();
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(10, GeometryStep.Create, Target, 1, CatalogTerm: 1, CatalogIndex: 7))).IsFalse();
    }

    /// <summary>Reject contradictory owners, missing evidence, mixed attempts and terminal rollback.</summary>
    [Test]
    public async Task CorruptHistoryCannotPass()
    {
        var events = Transfer();
        _ = await Assert.That(Valid(events)).IsTrue();
        _ = await Assert.That(RangeGeometryTrace.Replay([Whole], events, events.Count + 1, true)).IsFalse();
        foreach (var invalid in new[]
                 {
                     events[3] with { Sequence = 6 },
                     events[3] with { Plan = Move with { Attempt = Id(8) } },
                     events[4] with { Recoverable = false },
                     events[5] with { Group = Target, Applied = 2 },
                     events[6] with { Step = GeometryStep.Abort, Group = Catalog, Applied = 3 },
                     events[6] with { Step = GeometryStep.Reconfigure },
                     events[7] with { Step = GeometryStep.Serve, Group = Source, Applied = 1, Authority = Whole },
                     events[8] with { Step = GeometryStep.Retire, CatalogTerm = 1, CatalogIndex = 6 },
                 })
        {
            var trace = new RangeGeometryTrace([Whole]);
            for (var i = 0; i < invalid.Sequence - 1; i++)
                _ = await Assert.That(trace.Observe(events[i])).IsTrue();
            _ = await Assert.That(trace.Observe(invalid)).IsFalse();
        }
    }

    /// <summary>Every interrupted cut must fence the old owner and recover only the exact committed prefix.</summary>
    [Test]
    public async Task ElectionAtEveryTransferCut()
    {
        var cases = 0;
        foreach (var stopped in new[] { Source, Target, Catalog })
            for (var cut = 2; cut <= 10; cut++)
            {
                var history = Transfer();
                var watermark = Watermark(history, stopped, cut);
                history.Insert(cut, new RangeGeometryEvent(0, GeometryStep.Crash, stopped, 1));
                history.Insert(cut + 1, new RangeGeometryEvent(0, GeometryStep.Recover, stopped, 1, Term: 2, Applied: watermark, Recoverable: true));
                var trace = new RangeGeometryTrace([Whole]);
                await CheckElectionAsync(history, trace, stopped, cut);

                _ = await Assert.That(trace.CanServe(in Moved)).IsTrue();
                _ = await Assert.That(trace.CanServe(in Whole)).IsFalse();
                _ = await Assert.That(Valid(history)).IsTrue();
                history[cut + 1] = history[cut + 1] with { Recoverable = false };
                _ = await Assert.That(Valid(history)).IsFalse();
                cases++;
            }

        _ = await Assert.That(cases).IsEqualTo(27);
    }

    /// <summary>Every ordered shuffle of disjoint split plans is legal, but overlapping claims are not.</summary>
    [Test]
    public async Task IndependentSplitsInterleave()
    {
        var a = Whole with { End = 100 };
        var b = Moved with { Start = 100 };
        var first = new GeometryPlan(Id(50), GeometryAction.Split, a, null, a with { End = 50, Epoch = 2, Id = Id(51) }, a with { Start = 50, Epoch = 2, Id = Id(52) }, 1, 1);
        var second = new GeometryPlan(Id(60), GeometryAction.Split, b, null, b with { End = 200, Epoch = 3, Id = Id(61) }, b with { Start = 200, Epoch = 3, Id = Id(62) }, 1, 1);
        GeometryStep[] path = [GeometryStep.Reserve, GeometryStep.Fence, GeometryStep.Decide, GeometryStep.Activate, GeometryStep.Release, GeometryStep.Finish];
        var cases = 0;
        for (var mask = 0U; mask < 4096; mask++)
        {
            if (uint.PopCount(mask) != 6)
                continue;

            var trace = ReplayShuffle(mask, first, second, path);
            _ = await Assert.That(trace.CanServe(first.Successor) && trace.CanServe(second.Successor)).IsTrue();
            cases++;
        }

        _ = await Assert.That(cases).IsEqualTo(924);
    }

    /// <summary>A grant cannot reach a different decision or become spendable ahead of its activation.</summary>
    [Test]
    public async Task OccupiedMoveBindsBothDecisions()
    {
        var grant = new RangeGrantMove("cache", Move.Attempt, 1, Source, 0, Target, 0, 1, "key");
        var steps = Transfer();
        OccupiedBoundary[] history =
        [
            new(steps[0], null),
            new(steps[1], null),
            new(steps[2], grant, RangeGrantStep.Reserve),
            new(steps[3], grant, RangeGrantStep.Freeze, RangeGrantStep.Debit),
            new(steps[4], grant, RangeGrantStep.Seal),
            new(steps[5], grant, RangeGrantStep.Commit),
            new(steps[6], grant, RangeGrantStep.Credit),
            new(steps[7], null),
            new(steps[8], null),
            new(steps[9], null),
        ];

        _ = await Assert.That(Replay()).IsTrue();
        history[5] = new OccupiedBoundary(steps[5], grant, RangeGrantStep.Commit, RangeGrantStep.Credit);
        _ = await Assert.That(Replay()).IsFalse();
        history[5] = new OccupiedBoundary(steps[5], grant with { Attempt = Id(22) }, RangeGrantStep.Commit);
        _ = await Assert.That(Replay()).IsFalse();
        history[5] = new OccupiedBoundary(steps[5] with { Step = GeometryStep.Abort }, grant, RangeGrantStep.Commit);
        history[6] = new OccupiedBoundary(new RangeGeometryEvent(7, GeometryStep.Unfreeze, Source, 1, Move, Term: 1, Applied: 2), grant, RangeGrantStep.Credit);
        history[7] = new OccupiedBoundary(new RangeGeometryEvent(8, GeometryStep.Finish, Catalog, 1, Move, Term: 1, Applied: 5), null);
        history = history[..8];
        _ = await Assert.That(Replay()).IsFalse();
        history[5] = new OccupiedBoundary(history[5].Geometry, grant, RangeGrantStep.Abort);
        history[6] = new OccupiedBoundary(history[6].Geometry, null);
        _ = await Assert.That(Replay()).IsFalse();
        history[6] = new OccupiedBoundary(history[6].Geometry, grant, RangeGrantStep.Refund);
        _ = await Assert.That(Replay()).IsTrue();
        return;

        bool Replay()
        {
            return OccupiedRangeReplay.Verify([Whole], Move, grant, history, history.Length);
        }
    }

    [Test]
    public async Task PauseSurvivesElectionAtEachCut()
    {
        for (var cut = 2; cut <= 10; cut++)
        {
            var history = PausedTransfer(cut);
            _ = await Assert.That(Valid(history)).IsEqualTo(cut > 2);
            if (cut != 2)
                continue;
            history.Insert(5, new RangeGeometryEvent(6, GeometryStep.Resume, Catalog, 1, Term: 2, Applied: 4));
            for (var i = 6; i < history.Count; i++)
            {
                var item = history[i];
                history[i] = item with { Sequence = i + 1, Applied = item.Group == Catalog ? item.Applied + 1 : item.Applied };
            }

            _ = await Assert.That(Valid(history)).IsTrue();
        }
    }

    /// <summary>The activated target serves without a source. The reservation outlives both local cleanup and a catalog outage.</summary>
    [Test]
    public async Task PublicationAndCleanupHaveSeparateProofs()
    {
        var trace = new RangeGeometryTrace([Whole]);
        var steps = Transfer();
        for (var i = 0; i < 6; i++)
            _ = await Assert.That(trace.Observe(steps[i])).IsTrue();

        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(7, GeometryStep.Crash, Source, 1))).IsTrue();
        _ = await Assert.That(trace.Observe(steps[6] with { Sequence = 8 })).IsTrue();
        _ = await Assert.That(trace.Observe(steps[7] with { Sequence = 9 })).IsTrue();
        _ = await Assert.That(trace.Observe(steps[10] with { Sequence = 10 })).IsTrue();
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(11, GeometryStep.Recover, Source, 1, Term: 2, Applied: 1, Recoverable: true))).IsTrue();
        _ = await Assert.That(trace.CanServe(in Whole)).IsFalse();
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(12, GeometryStep.Crash, Catalog, 1))).IsTrue();
        _ = await Assert.That(trace.Observe(steps[8] with { Sequence = 13, Term = 2 })).IsTrue();
        _ = await Assert.That(trace.Observe(steps[9] with { Sequence = 14 })).IsFalse();
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(14, GeometryStep.Create, Id(19), 1, CatalogTerm: 1, CatalogIndex: 6))).IsFalse();
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(14, GeometryStep.Recover, Catalog, 1, Term: 2, Applied: 5, Recoverable: true))).IsTrue();
        var reverse = Move with { Attempt = Id(22), Parent = Moved, Successor = Whole with { Id = Id(23), Epoch = 3 } };
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(15, GeometryStep.Reserve, Catalog, 1, reverse, Term: 2, Applied: 6))).IsFalse();
        _ = await Assert.That(trace.Observe(steps[9] with { Sequence = 15, Term = 2 })).IsTrue();
        _ = await Assert.That(trace.Observe(new RangeGeometryEvent(16, GeometryStep.Reserve, Catalog, 1, reverse, Term: 2, Applied: 7))).IsTrue();
    }

    /// <summary>Manifest identity and external witness counts must survive artifact replay.</summary>
    [Test]
    public async Task RejectIncompleteOrMixedArtifacts()
    {
        var history = Transfer();
        var expected = new RangeTraceManifest(Id(81), Id(82), "candidate", history.Count, "lost-reply");
        var frames = history.ConvertAll(item => new RangeTraceFrame<RangeGeometryEvent>(
            1,
            expected.Cluster,
            expected.Run,
            expected.Revision,
            int.CreateChecked(item.Sequence),
            Move.Attempt,
            "key-id",
            item.Sequence == 3 ? expected.RequiredFault : null,
            item));

        _ = await Assert.That(Replay()).IsNull();
        var third = frames[2];
        frames[2] = third with { WitnessedFault = null };
        _ = await Assert.That(Replay()?.Reason).IsEqualTo("Missing fault witness");
        frames[2] = third with { Revision = "older" };
        _ = await Assert.That(Replay()?.Position).IsEqualTo(3L);
        frames[2] = third with { Event = third.Event with { Term = 0 } };
        _ = await Assert.That(Replay()).IsEqualTo(new RangeTraceFailure(3, Move.Attempt, "key-id", "Transition rejected"));
        frames[2] = third;
        frames.RemoveAt(frames.Count - 1);
        _ = await Assert.That(Replay()?.Reason).IsEqualTo("Truncated history");
        return;

        RangeTraceFailure? Replay()
        {
            return RangeTraceReplay.Check(expected, frames, new RangeGeometryTrace([Whole]).Observe);
        }
    }

    /// <summary>Split and merge preserve exact coverage even at the last finite hash.</summary>
    [Test]
    public async Task ReplaceGeometryOnce()
    {
        foreach (var boundary in new UInt128[] { 1, (UInt128)1 << 63, ulong.MaxValue })
        {
            var left = Whole with { Id = Id(6), End = boundary, Epoch = 2 };
            var right = Whole with { Id = Id(7), Start = boundary, Epoch = 2 };
            var split = new GeometryPlan(Id(8), GeometryAction.Split, Whole, null, left, right, 1, 1);
            var merged = Whole with { Id = Id(9), Epoch = 3 };
            var merge = new GeometryPlan(Id(10), GeometryAction.Merge, left, right, merged, null, 1, 1);
            var trace = new RangeGeometryTrace([Whole]);
            _ = await Assert.That(trace.Observe(new RangeGeometryEvent(1, GeometryStep.Reserve, Catalog, 1, split with { Right = right with { Start = 0 } }, Term: 1, Applied: 1)))
                            .IsFalse();
            var seq = 0;
            foreach (var plan in new[] { split, merge })
                foreach (var step in new[] { GeometryStep.Reserve, GeometryStep.Fence, GeometryStep.Decide, GeometryStep.Activate, GeometryStep.Release, GeometryStep.Finish })
                {
                    var group = step is GeometryStep.Reserve or GeometryStep.Decide or GeometryStep.Finish ? Catalog : Source;
                    var item = new RangeGeometryEvent(++seq, step, group, 1, plan, Term: 1, Applied: ulong.CreateChecked(seq), Recoverable: true);
                    _ = await Assert.That(trace.Observe(item)).IsTrue();
                    if (step != GeometryStep.Decide)
                        continue;
                    _ = await Assert.That(trace.CanServe(plan.Parent)).IsFalse();
                    _ = await Assert.That(trace.CanServe(plan.Successor)).IsFalse();
                }

            _ = await Assert.That(trace.CanServe(in merged)).IsTrue();
            _ = await Assert.That(trace.CanServe(in right)).IsFalse();
            _ = await Assert.That(trace.CanServe(in left)).IsFalse();
        }
    }

    private static async Task CheckElectionAsync(List<RangeGeometryEvent> history, RangeGeometryTrace trace, Guid stopped, int cut)
    {
        for (var i = 0; i < history.Count; i++)
        {
            var item = history[i] with { Sequence = i + 1 };
            if (i > cut + 1 && item.Group == stopped)
                item = item with { Term = 2 };
            history[i] = item;
            _ = await Assert.That(trace.Observe(item)).IsTrue();
            _ = await Assert.That(trace.CanServe(in Whole) && trace.CanServe(in Moved)).IsFalse();
            var completed = i < cut ? i + 1 : Math.Max(cut, i - 1);
            _ = await Assert.That(trace.CanServe(in Whole)).IsEqualTo(completed < 4 && (i != cut || stopped != Source));
            _ = await Assert.That(trace.CanServe(in Moved)).IsEqualTo(completed >= 7 && (i != cut || stopped != Target));
        }
    }

    private static Guid Id(int n) => new(n, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static List<RangeGeometryEvent> PausedTransfer(int cut)
    {
        var history = Transfer();
        ulong index = 2;
        for (var i = 0; i < cut; i++)
        {
            if (history[i].Group == Catalog)
                index = history[i].Applied;
        }

        history.Insert(cut, new RangeGeometryEvent(0, GeometryStep.Pause, Catalog, 1, Term: 1, Applied: index + 1));
        history.Insert(cut + 1, new RangeGeometryEvent(0, GeometryStep.Crash, Catalog, 1));
        history.Insert(cut + 2, new RangeGeometryEvent(0, GeometryStep.Recover, Catalog, 1, Term: 2, Applied: index + 1, Recoverable: true));
        for (var i = cut; i < history.Count; i++)
        {
            var item = history[i] with { Sequence = i + 1 };
            if (i > cut + 2 && item.Group == Catalog)
                item = item with { Term = 2, Applied = item.Applied + 1 };
            history[i] = item;
        }

        return history;
    }

    private static RangeGeometryTrace ReplayShuffle(uint mask, GeometryPlan first, GeometryPlan second, GeometryStep[] path)
    {
        var trace = new RangeGeometryTrace([first.Parent, second.Parent]);
        var i = 0;
        var j = 0;
        for (var k = 0; k < 12; k++)
        {
            var pickFirst = (mask & (1U << k)) != 0;
            var plan = pickFirst ? first : second;
            var step = path[pickFirst ? i++ : j++];
            var owner = step is GeometryStep.Reserve or GeometryStep.Decide or GeometryStep.Finish ? Catalog : plan.Parent.Owner;
            var item = new RangeGeometryEvent(k + 1, step, owner, 1, plan, Term: 1, Applied: ulong.CreateChecked(k) + 1, Recoverable: true);
            if (!trace.Observe(item))
                throw new InvalidOperationException($"Rejected shuffle {mask} at {k}.");
        }

        return trace;
    }

    private static List<RangeGeometryEvent> Transfer() =>
    [
        new(1, GeometryStep.Create, Target, 1, CatalogTerm: 1, CatalogIndex: 1),
        new(2, GeometryStep.Ready, Target, 1, Recoverable: true, CatalogTerm: 1, CatalogIndex: 2),
        new(3, GeometryStep.Reserve, Catalog, 1, Move, Term: 1, Applied: 3),
        new(4, GeometryStep.Fence, Source, 1, Move, Term: 1, Applied: 1),
        new(5, GeometryStep.Seal, Target, 1, Move, Term: 1, Applied: 1, Recoverable: true),
        new(6, GeometryStep.Decide, Catalog, 1, Move, Term: 1, Applied: 4),
        new(7, GeometryStep.Activate, Target, 1, Move, Term: 1, Applied: 2, Recoverable: true),
        new(8, GeometryStep.Publish, Catalog, 1, Move, Term: 1, Applied: 5),
        new(9, GeometryStep.Release, Source, 1, Move, Term: 1, Applied: 2),
        new(10, GeometryStep.Finish, Catalog, 1, Move, Term: 1, Applied: 6),
        new(11, GeometryStep.Serve, Target, 1, Authority: Moved, Term: 1, Applied: 2),
    ];

    private static bool Valid(List<RangeGeometryEvent> history) => RangeGeometryTrace.Replay([Whole], history, history.Count, true);

    private static ulong Watermark(List<RangeGeometryEvent> history, Guid stopped, int cut)
    {
        var watermark = 0UL;
        for (var i = 0; i < cut; i++)
        {
            if (history[i].Group == stopped)
                watermark = history[i].Applied;
            if (stopped == Catalog && history[i].CatalogIndex != 0)
                watermark = history[i].CatalogIndex;
        }

        return watermark;
    }
}
