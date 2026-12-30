using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Testing;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks range telemetry worker.</summary>
public sealed class RangeTelemetryWorkerTests
{
    private static readonly Guid Group = Guid.NewGuid();
    private static readonly Guid Range = Guid.NewGuid();

    /// <summary>Checks the default sampling window and freshness limit without a process test override.</summary>
    [Test]
    public async Task DefaultSamplingWindow()
    {
        _ = await Assert.That(RangeSamplingPolicy.Duration).IsEqualTo(TimeSpan.FromSeconds(10));
        _ = await Assert.That(RangeSamplingPolicy.MaximumAge).IsEqualTo(TimeSpan.FromSeconds(20));
    }

    /// <summary>Checks that election and lost sample require new continuous windows.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ElectionOrGapResetsSampleWindows(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var meter = new RangeTelemetry(clock);
        var state = State();
        var resources = Sample(2);
        var fail = false;
        using var worker = new RangeTelemetryWorker("a", clock, () => state, meter, _ => fail ? throw new IOException("Log closing.") : ValueTask.FromResult(resources));
        await worker.SampleAsync(token);
        _ = await Assert.That(meter.Latest).IsNull();

        for (var i = 0; i < 100; i++)
            meter.Client(Group, Range, ulong.CreateChecked(i), false, 32, (10, 0), RangeClientOutcome.Success);
        await TickAsync();
        var warm = meter.Latest!;
        _ = await Assert.That(warm.Demand.Rows[0].Bins.Length).IsEqualTo(1);
        _ = await Assert.That(warm.Demand.Rows[0].Bins[0].Reads).IsEqualTo(100L);
        _ = await Assert.That(warm.Demand.Rows[0].Bins[0].Bytes).IsEqualTo(3200L);
        _ = await Assert.That(warm.Confidence(state, Group, Range, clock, Live(2))).IsEqualTo(RangeConfidence.Ready);
        _ = await Assert.That(warm.Confidence(state, Group, Group, clock, Live(2))).IsEqualTo(RangeConfidence.Missing);
        _ = await Assert.That(warm.Confidence(state with { Revision = state.Revision + 1 }, Group, Range, clock, Live(2))).IsEqualTo(RangeConfidence.Missing);

        _ = await Assert.That(warm.Confidence(state, Group, Range, clock, default)).IsEqualTo(RangeConfidence.Missing);
        _ = await Assert.That(warm.Confidence(state, Group, Range, clock, Live(3))).IsEqualTo(RangeConfidence.Missing);
        _ = await Assert.That(warm.Confidence(state, Group, Range, clock, Live(2) with { HasAuthority = false })).IsEqualTo(RangeConfidence.Missing);
        _ = await Assert.That(warm.Confidence(state, Group, Range, clock, Live(2) with { HighestObservedTerm = 3 })).IsEqualTo(RangeConfidence.Missing);
        resources = Sample(3);
        await TickAsync();
        _ = await Assert.That(meter.Latest).IsNull();
        await TickAsync();
        _ = await Assert.That(meter.Latest!.Confidence(state, Group, Range, clock, Live(3))).IsEqualTo(RangeConfidence.Idle);
        fail = true;
        await TickAsync();
        _ = await Assert.That(meter.Latest).IsNull();
        fail = false;
        await TickAsync();
        _ = await Assert.That(meter.Latest).IsNull();
        await TickAsync();
        _ = await Assert.That(meter.Latest.Confidence(state, Group, Range, clock, Live(3))).IsEqualTo(RangeConfidence.Idle);
        _ = await Assert.That(warm.Confidence(state, Group, Range, clock, Live(2))).IsEqualTo(RangeConfidence.Stale);
        return;

        async Task TickAsync()
        {
            clock.Advance(TimeSpan.FromSeconds(10));
            await worker.SampleAsync(token);
        }
    }

    /// <summary>Checks that follower and partial resource counters cannot declare coldness.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task PartialCountersCannotProveColdness(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var state = State();
        var meter = new RangeTelemetry(clock);
        using var worker = new RangeTelemetryWorker("b", clock, () => state, meter, static _ => ValueTask.FromResult(Sample(1)));
        await worker.SampleAsync(token);
        clock.Advance(TimeSpan.FromSeconds(10));
        await worker.SampleAsync(token);
        var follower = meter.Latest!;
        _ = await Assert.That(follower.Confidence(state, Group, Range, clock, Live(1))).IsEqualTo(RangeConfidence.Missing);
        var partial = follower with { Node = "a", Resources = Sample(1) with { Complete = false } };
        _ = await Assert.That(partial.Confidence(state, Group, Range, clock, Live(1))).IsEqualTo(RangeConfidence.Missing);
        var gap = follower with { Node = "a", Resources = Sample(1) with { WindowTicks = TimeSpan.FromSeconds(25).Ticks } };
        _ = await Assert.That(gap.Confidence(state, Group, Range, clock, Live(1))).IsEqualTo(RangeConfidence.Missing);
    }

    /// <summary>Checks that storage requires fresh complete local coverage.</summary>
    /// <param name="token">Cancels the scenario.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task StorageNeedsFreshLocalCoverage(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var state = State();
        var meter = new RangeTelemetry(clock);
        var other = Guid.NewGuid();
        var calls = 0;
        using var worker = new RangeTelemetryWorker(
            "a",
            clock,
            () => state,
            meter,
            static _ => ValueTask.FromResult(Sample(2)),
            (_, _) => ValueTask.FromResult<RangeStorageEstimate[]?>(
                ++calls == 1 ? null : [new RangeStorageEstimate(Group, Range, 1, 23, 19) { Started = clock.GetTimestamp() }, new RangeStorageEstimate(other, Guid.NewGuid(), 0, 0, 0) { Started = clock.GetTimestamp() }]));
        await worker.SampleAsync(token);
        await worker.MeasureStorageAsync(token);
        clock.Advance(TimeSpan.FromSeconds(1));
        await worker.MeasureStorageAsync(token);
        clock.Advance(TimeSpan.FromSeconds(9));
        await worker.SampleAsync(token);
        var window = meter.Latest!;
        _ = await Assert.That(window.Storage!.Length).IsEqualTo(1);
        _ = await Assert.That(window.TryStorage(Group, null, clock, out var group)).IsTrue();
        _ = await Assert.That(group.ResidentBytes).IsEqualTo(23L);
        _ = await Assert.That(group.BackedBytes).IsEqualTo(19L);
        var changed = window.Storage[0] with { MembershipChanges = 1 };
        var churn = window with { Storage = [changed] };
        _ = await Assert.That(churn.TryStorage(Group, null, clock, out var approximate)).IsTrue();
        _ = await Assert.That(approximate.MembershipChanges).IsEqualTo(1L);
        var uncertain = window with { Storage = [changed with { Entries = 0 }] };
        _ = await Assert.That(uncertain.TryStorage(Group, Range, clock, out _)).IsFalse();
        _ = await Assert.That(window.TryStorage(Group, Range, clock, out var item)).IsTrue();
        _ = await Assert.That(item.Entries).IsEqualTo(1L);
        _ = await Assert.That(window.TryStorage(other, null, clock, out _)).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(12));
        _ = await Assert.That(window.TryStorage(Group, Range, clock, out _)).IsFalse();
    }

    /// <summary>Checks measured leader load, stable storage, revision changes and expiry without resampling.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task ExportsOnlyMatchingLiveRanges(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var meter = new RangeTelemetry(clock);
        var state = State();
        using var worker = new RangeTelemetryWorker("a", clock, () => state, meter, static _ => ValueTask.FromResult(Sample(2)));
        await worker.SampleAsync(token);
        meter.Client(Group, Range, 1, true, 16, (10, 0), RangeClientOutcome.Success);
        var size = new RangeStorageEstimate(Group, Range, 2, 128, 48) { Started = clock.GetTimestamp() };
        clock.Advance(TimeSpan.FromSeconds(10));
        await worker.SampleAsync(token);
        var sample = meter.Latest! with { Storage = [size] };
        var output = new StringBuilder();
        RangeMetrics.Append(output, sample, state, clock);
        var labels = $"{{group=\"{Group:D}\",range=\"{Range:D}\",term=\"2\"}}";
        _ = await Assert.That(output.ToString()).Contains($"squirix_range_writes_per_second{labels} 0.1\n", StringComparison.Ordinal);
        _ = await Assert.That(output.ToString()).Contains($"squirix_range_resident_bytes{labels} 128\n", StringComparison.Ordinal);
        _ = await Assert.That(output.ToString()).Contains($"squirix_range_backed_bytes{labels} 48\n", StringComparison.Ordinal);
        _ = output.Clear();
        RangeMetrics.Append(output, sample with { Storage = [size with { MembershipChanges = 1 }] }, state, clock);
        _ = await Assert.That(output.ToString()).DoesNotContain("resident_bytes", StringComparison.Ordinal);
        _ = output.Clear();
        RangeMetrics.Append(output, sample with { Node = "b" }, state, clock);
        var transition = sample.Resources with { Groups = [sample.Resources.Groups[0] with { Term = 3, Complete = false }] };
        RangeMetrics.Append(output, sample with { Resources = transition }, state, clock);
        RangeMetrics.Append(output, sample, state with { Revision = state.Revision + 1 }, clock);
        clock.Advance(TimeSpan.FromSeconds(21));
        RangeMetrics.Append(output, sample, state, clock);
        _ = await Assert.That(output.Length).IsEqualTo(0);
    }

    /// <summary>A published prefix contributes demand under its target group and the parent range exactly once.</summary>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    public async Task ExportsHandoffDemandUnderEachLeaderTerm(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var meter = new RangeTelemetry(clock);
        var target = Guid.NewGuid();
        var overlay = new RangeCatalogOverlay(Range, 1, Group, target, Guid.NewGuid(), Guid.NewGuid(), 1, 1, 7, 2, 3, 4, new string('a', 64), "cache", "cursor");
        var state = State();
        var map = state.Ranges!;
        var metadata = map.Metadata with { Overlays = [overlay, overlay with { Attempt = Guid.NewGuid(), Decision = 8 }] };
        state = state with { Ranges = map with { Metadata = metadata } };
        var owner = Sample(2).Groups[0];
        var destination = owner with { GroupId = target, Term = 5 };
        var resources = Sample(2) with { Groups = [owner, destination] };
        using var worker = new RangeTelemetryWorker("a", clock, () => state, meter, _ => ValueTask.FromResult(resources));
        await worker.SampleAsync(token);
        var cut = RangePartitioner.Hash(overlay.Key);
        meter.Client(target, Range, cut, false, 16, (10, 0), RangeClientOutcome.Success);
        meter.Client(Group, Range, cut + 1, true, 16, (10, 0), RangeClientOutcome.Success);
        clock.Advance(RangeSamplingPolicy.Duration);
        await worker.SampleAsync(token);

        var sample = await Assert.That(meter.Latest).IsNotNull();
        var output = new StringBuilder();
        RangeMetrics.Append(output, sample, state, clock);
        var read = $"squirix_range_reads_per_second{{group=\"{target:D}\",range=\"{Range:D}\",term=\"5\"}} 0.1\n";
        var write = $"squirix_range_writes_per_second{{group=\"{Group:D}\",range=\"{Range:D}\",term=\"2\"}} 0.1\n";
        var text = output.ToString();
        _ = await Assert.That(text).Contains(write, StringComparison.Ordinal);
        _ = await Assert.That(text).Contains(read, StringComparison.Ordinal);
        _ = await Assert.That(text.IndexOf(read, StringComparison.Ordinal)).IsEqualTo(text.LastIndexOf(read, StringComparison.Ordinal));
        _ = output.Clear();
        RangeMetrics.Append(output, sample with { Resources = resources with { Groups = [destination] } }, state, clock);
        _ = await Assert.That(output.ToString()).Contains(read, StringComparison.Ordinal);
        _ = await Assert.That(output.ToString()).DoesNotContain($"group=\"{Group:D}\"", StringComparison.Ordinal);
    }

    private static GroupLeaderView Live(ulong term) => new(true, true, false, term, term, default);

    private static RangeHostResources Sample(ulong term) => new(
        TimeSpan.FromSeconds(10).Ticks,
        0,
        0,
        0,
        0,
        0,
        0,
        [new RangeGroupResources(Group, "a", term, 0, 0, 0, 0, 0, true) { TransferBytes = 0 }],
        true)
    { TransferBytes = 0 };

    private static CatalogCheckpoint State() => new(Guid.NewGuid(), 8, null)
    {
        Ranges = new RangeCatalogState(
            8,
            [new RangeRoute(Range, 0, RangeBoundaryCodec.EndOfSpace, Group, 1)],
            new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])),
    };
}
