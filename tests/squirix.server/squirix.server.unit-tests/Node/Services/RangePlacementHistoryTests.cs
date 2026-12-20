using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

public sealed class RangePlacementHistoryTests
{
    [Test]
    public async Task HotStreakRequiresDistinctConsecutiveWindowsAtOneTerm()
    {
        var trace = new Trace();
        var first = trace.Next(100);
        trace.Add(first, 8100);
        _ = await Assert.That(trace.Add(first, 8100)).IsEqualTo(RangePlacementHistory.Result.Waiting);
        _ = await Assert.That(trace.Count.Hot).IsEqualTo(1);
        trace.Add(trace.Next(100), 8900);
        trace.Add(trace.Next(100), 8800);
        _ = await Assert.That(trace.Count.Hot).IsEqualTo(3);
        _ = await Assert.That(trace.Count.Noise).IsEqualTo(800);
        trace.Add(trace.Next(100, 2), 8800);
        _ = await Assert.That(trace.Count.Hot).IsEqualTo(1);
        trace.Add(trace.Next(100, 2), 8800, 3);
        _ = await Assert.That(trace.Count.Hot).IsEqualTo(1);
        trace.Next(100);
        trace.Add(trace.Next(100, 2), 8800, 3);
        _ = await Assert.That(trace.Count.Hot).IsEqualTo(1);
        trace.Add(trace.Next(99, 2), 8800, 3);
        _ = await Assert.That(trace.Count.Hot).IsEqualTo(0);
    }

    [Test]
    public async Task OnlyCompleteColdWindowsSurviveUntilRebound()
    {
        var trace = new Trace();
        for (int i = 0; i < 12; i++)
            trace.Add(trace.Next(0), 3000);
        _ = await Assert.That(trace.Count.Cold).IsEqualTo(12);
        trace.Add(trace.Next(1), 3000);
        _ = await Assert.That(trace.Count.Cold).IsEqualTo(0);
        trace.Add(trace.Next(0), 3000);
        var burst = trace.Next(0);
        var churn = Trace.Row(0) with { Expirations = 20, Evictions = 1 };
        trace.Add(burst with { Demand = burst.Demand with { Rows = [churn] } }, 3000);
        _ = await Assert.That(trace.Count.Cold).IsEqualTo(0);
        var stale = trace.Next(0);
        trace.Clock.Advance(TimeSpan.FromSeconds(21));
        _ = await Assert.That(trace.Add(stale, 3000)).IsEqualTo(RangePlacementHistory.Result.Missing);
        _ = await Assert.That(trace.Count.Cold).IsEqualTo(0);
        var incomplete = trace.Next(0);
        _ = await Assert.That(trace.Add(incomplete with { Revision = 7 }, 3000)).IsEqualTo(RangePlacementHistory.Result.Missing);
        _ = await Assert.That(trace.Add(incomplete with { Demand = incomplete.Demand with { Complete = false } }, 3000))
            .IsEqualTo(RangePlacementHistory.Result.Missing);
    }

    private sealed class Trace
    {
        private static readonly Guid Group = Guid.NewGuid();
        private static readonly Guid Range = Guid.NewGuid();
        private readonly RangePlacementHistory _history = new();
        private readonly CatalogCheckpoint _state = new(Guid.NewGuid(), 8, null, null)
        {
            Ranges = new RangeCatalogState(8, [new RangeRoute(Range, 0, RangeBoundaryCodec.EndOfSpace, Group, 1)],
                new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])),
        };

        private long _sequence;

        internal FakeTimeProvider Clock { get; } = new();

        internal RangePlacementHistory.Streak Count => _history.For(Range);

        internal static RangeDemand Row(int reads) => new(Group, Range, reads, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, [], []);

        internal RangeObservation Next(int reads, ulong term = 1)
        {
            long start = Clock.GetTimestamp();
            Clock.Advance(RangeSamplingPolicy.Duration);
            var window = new RangeDemandWindow(RangeSamplingPolicy.From(_state.Ranges!.Metadata.Policy), ++_sequence,
                start, Clock.GetTimestamp(), true, reads == 0 ? [] : [Row(reads)]);
            var sample = new RangeHostResources(RangeSamplingPolicy.Duration.Ticks, 0, 0, 0, 0, 0, 0,
                [new RangeGroupResources(Group, "a", term, 0, 0, 0, 0, 0, true)], true);
            return new RangeObservation("a", _state.ClusterId, 8, 8, window, sample);
        }

        internal RangePlacementHistory.Result Add(RangeObservation window, int pressure, ulong term = 1) =>
            _history.Advance(_state, term, [window], new Dictionary<string, int> { ["a"] = pressure }, Clock);
    }
}
