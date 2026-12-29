using System;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.RangePlannerTrace;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Fixed RF3 traces cross catalog validation, observation admission, history and scoring.</summary>
public sealed class RangeAdaptivePlannerTests
{
    /// <summary>The third cut is unusable once stale. A coordinator term change also starts a fresh streak.</summary>
    [Test]
    public async Task ElectionAndStalenessRequireNewEvidence()
    {
        var trace = new Trace();
        _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        var stale = trace.Next();
        trace.Clock.Advance(RangeSamplingPolicy.MaximumAge + TimeSpan.FromSeconds(1));
        _ = await Assert.That(trace.Observe(stale)).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next(), 3)).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next(), 3)).IsNull();
        _ = await Assert.That(trace.Observe(trace.Next(), 3)?.Kind).IsEqualTo(RangePlacementKind.Leader);
    }

    /// <summary>Outside observation mode a disabled leadership action must not win even if it would reduce CPU pressure.</summary>
    [Test]
    public async Task HonorsLeadershipOutsideObserveMode()
    {
        var disabled = new Trace(observeOnly: false);
        var enabled = new Trace(observeOnly: false, leader: true);
        for (var i = 0; i < 3; i++)
        {
            _ = await Assert.That(disabled.Observe(disabled.Next())).IsNull();
            var choice = enabled.Observe(enabled.Next());
            if (i == 2)
                _ = await Assert.That(choice?.Kind).IsEqualTo(RangePlacementKind.Leader);
        }
    }

    /// <summary>A single hot key cannot be divided. Do not shift it onto equally busy hosts.</summary>
    [Test]
    public async Task IndivisibleHotKeyStaysWithoutRoom()
    {
        var trace = new Trace();
        for (var i = 0; i < 12; i++)
        {
            var windows = trace.Next(true);
            _ = await Assert.That(RangeObservationSet.Valid(trace.State, windows, trace.Clock)).IsTrue();
            var report = trace.Report(windows);
            _ = await Assert.That(report.Choice).IsNull();
            _ = await Assert.That(report.Status).IsEqualTo(RangePlacementHistory.Result.Accepted);
            _ = await Assert.That(report.Indivisible).IsEqualTo(i < 2 ? 0 : 1);
        }

        // The same indivisible demand can benefit from leadership relocation once capacity returns.
        _ = await Assert.That(trace.Observe(trace.Next())?.Kind).IsEqualTo(RangePlacementKind.Leader);
    }

    /// <summary>A new RF3 leader sends two copies instead of receiving one. Include client traffic on its new host.</summary>
    [Test]
    public async Task LeaderMoveCountsFanoutAndClients()
    {
        var trace = new Trace();
        for (var i = 0; i < 3; i++)
        {
            var report = trace.Report(trace.NetworkWindow(true));
            _ = await Assert.That(report.Status).IsEqualTo(RangePlacementHistory.Result.Accepted);
            _ = await Assert.That(report.Choice).IsNull();
        }

        // Removing only the catalog load leaves 60% fanout plus 10% client demand on the new leader.
        var choice = await Assert.That(trace.Observe(trace.NetworkWindow(false))).IsNotNull();
        _ = await Assert.That(choice.Kind).IsEqualTo(RangePlacementKind.Leader);
        _ = await Assert.That(choice.Target).IsEqualTo("b");
        _ = await Assert.That(choice.Before).IsEqualTo(9000);

        // At 2^24 B/s the two rates round up to 10066330 + 1677722 B/s, then to 7001 bp.
        _ = await Assert.That(choice.Settled).IsEqualTo(7001);
    }

    /// <summary>A learner absorbs future growth only. The removed copy and catch-up writes stay charged.</summary>
    [Test]
    public async Task OnlyFreeHostsProjectPostCatchUpGrowth()
    {
        var trace = new Trace(spare: true);
        _ = await Assert.That(trace.Observe(trace.MemoryWindow())).IsNull();
        _ = await Assert.That(trace.Observe(trace.MemoryWindow())).IsNull();
        var choice = await Assert.That(trace.Observe(trace.MemoryWindow())).IsNotNull();
        _ = await Assert.That(choice.Kind).IsEqualTo(RangePlacementKind.Replica);
        _ = await Assert.That(choice.SourceNode).IsEqualTo("b");
        _ = await Assert.That(choice.Target).IsEqualTo("d");
        _ = await Assert.That(choice.ReplicatedBytes).IsEqualTo(24L << 20);
        _ = await Assert.That(choice.Before).IsEqualTo(9083);
        _ = await Assert.That(choice.Peak).IsGreaterThan(choice.Before);

        // 672 MiB of measured RSS / (80% of 1 GiB), plus ongoing writes until promotion.
        _ = await Assert.That(choice.Settled).IsGreaterThan(8203);
        _ = await Assert.That(choice.Settled).IsLessThan(choice.Before - 500);
        _ = await Assert.That((choice with { Id = Id(22) }).HasShape()).IsTrue();
    }

    /// <summary>Cold neighbors need twelve complete windows before a consolidation recommendation.</summary>
    [Test]
    public async Task QuietPeriodAllowsLocalMerge()
    {
        var trace = new Trace(true);
        for (var i = 0; i < 11; i++)
            _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        var choice = await Assert.That(trace.Observe(trace.Next())).IsNotNull();
        _ = await Assert.That(choice.Kind).IsEqualTo(RangePlacementKind.Merge);
        _ = await Assert.That(choice.Range).IsEqualTo(RangePlannerTrace.Range);
        _ = await Assert.That(choice.Neighbor).IsEqualTo(Neighbor);
        _ = await Assert.That(choice.ReplicatedBytes).IsEqualTo(0L);
    }

    /// <summary>Checks that rejects invalid and concurrent policy edits atomically.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectConcurrentOrInvalidPolicyEdit()
    {
        var state = new Trace().State;
        var policy = state.Ranges!.Metadata.Policy;
        foreach (var invalid in new[]
                 {
                     policy with { Revision = 2 }, policy with { Version = 2 }, policy with { Low = 0 },
                     policy with { High = policy.Low }, policy with { High = 10000 },
                     policy with { Concurrency = 0 }, policy with { Concurrency = 5 },
                 })
        {
            var edit = new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: invalid with { Paused = true });
            _ = await Assert.That(ReferenceEquals(state, RangeDecisionLedger.Apply(state, edit, 5, 2))).IsTrue();
        }

        var first = new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: policy with { Low = 2000 });
        var next = RangeDecisionLedger.Apply(state, first, 5, 2);
        var competing = first with { Policy = policy with { High = 9500 } };
        _ = await Assert.That(ReferenceEquals(next, RangeDecisionLedger.Apply(next, competing, 6, 2))).IsTrue();
        _ = await Assert.That(ReferenceEquals(next, RangeDecisionLedger.Apply(next, competing with { ExpectedRevision = 5 }, 6, 2))).IsTrue();
        _ = await Assert.That(next.Ranges!.Metadata.Policy).IsEqualTo(policy with { Low = 2000, Revision = 5 });
    }

    /// <summary>No spare voter, insufficient overlapping space or no proven growth means no memory relief.</summary>
    /// <param name="spare">Whether spare capacity is available.</param>
    /// <param name="tight">Whether to use a constrained budget.</param>
    /// <param name="growing">Whether demand increases.</param>
    [Test]
    [Arguments(false, false, true)]
    [Arguments(true, true, true)]
    [Arguments(true, false, false)]
    public async Task RejectsFutileMemoryMoves(bool spare, bool tight, bool growing)
    {
        var trace = new Trace(spare: spare);
        for (var i = 0; i < 4; i++)
        {
            var report = trace.Report(trace.MemoryWindow(tight, growing));
            _ = await Assert.That(report.Status).IsEqualTo(RangePlacementHistory.Result.Accepted);
            _ = await Assert.That(report.Choice).IsNull();
            if (i >= 2 && tight)
                _ = await Assert.That(report.Rejections.ContainsKey(RangePlacementScoring.Rejection.Peak)).IsTrue();
        }
    }

    /// <summary>A sustained CPU imbalance moves leadership in the forecast only. Equal voters tie by node ID.</summary>
    [Test]
    public async Task ReplaysSameChoiceAcrossObservationOrders()
    {
        var trace = new Trace();
        var reversed = new RangeAdaptivePlanner(trace.Clock);
        for (var i = 1; i <= 3; i++)
        {
            var windows = trace.Next();
            var choice = trace.Observe(windows);
            Array.Reverse(windows);
            var replay = reversed.Observe(trace.State, 2, windows).Choice;
            _ = await Assert.That(replay).IsEqualTo(choice);
            if (i < 3)
            {
                _ = await Assert.That(choice).IsNull();
                continue;
            }

            var placement = await Assert.That(choice).IsNotNull();
            _ = await Assert.That(placement.Kind).IsEqualTo(RangePlacementKind.Leader);
            _ = await Assert.That(placement.Group).IsEqualTo(Group);
            _ = await Assert.That(placement.LeaderTerm).IsEqualTo(7UL);
            _ = await Assert.That(placement.SourceNode).IsEqualTo("a");
            _ = await Assert.That(placement.Target).IsEqualTo("b");
            _ = await Assert.That(placement.Before).IsEqualTo(9000);
            _ = await Assert.That(placement.Settled).IsEqualTo(5500);
            _ = await Assert.That(placement.ReplicatedBytes).IsEqualTo(0L);
            _ = await Assert.That(placement.Id).IsEqualTo(Guid.Empty);
            _ = await Assert.That((placement with { Id = Id(5) }).HasShape()).IsTrue();
        }

        _ = await Assert.That(trace.State.Ranges!.Metadata.Placement.Pending).IsNull();
    }

    /// <summary>A flat voter or catch-up beyond the horizon removes the apparent gain.</summary>
    /// <param name="slow">Whether to simulate a slow participant.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RequiresCorroboratedGrowthBeyondCatchUp(bool slow)
    {
        var trace = new Trace(spare: true);
        for (var i = 0; i < 3; i++)
        {
            var windows = trace.MemoryWindow();
            var sample = windows[2];
            var storage = sample.Storage![0];
            windows[2] = sample with
            {
                Storage = [slow ? storage with { BackedBytes = 120L << 20 } : storage with { ResidentBytes = 12L << 20 }],
            };
            var report = trace.Report(windows);
            _ = await Assert.That(report.Status).IsEqualTo(RangePlacementHistory.Result.Accepted);
            _ = await Assert.That(report.Choice).IsNull();
            if (i == 2)
                _ = await Assert.That(report.Examined).IsGreaterThan(0);
        }
    }

    /// <summary>Checks that pause wins over delayed plan and requires fresh evidence after resume.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task ResumeNeedsFreshEvidenceAfterPause()
    {
        var trace = new Trace(observeOnly: false, leader: true);
        var state = trace.State;
        var policy = state.Ranges!.Metadata.Policy;
        for (var i = 0; i < 2; i++)
            _ = await Assert.That(trace.Observe(trace.Next())).IsNull();
        var samples = trace.Next();
        var report = trace.Report(samples);
        var proposal = RangePlacementWorker.Proposal(state, 2, report);
        _ = await Assert.That(proposal?.Intent).IsNotNull();
        _ = await Assert.That(RangePlacementWorker.Proposal(state, 3, report)).IsNull();
        var accepted = proposal!.Intent!.Apply(state, 5);
        accepted.Validate();
        _ = await Assert.That(accepted.Ranges!.Metadata.Placement.Pending).IsEqualTo(proposal.Intent.Intent);

        var stop = new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: policy with { Paused = true });
        var paused = RangeDecisionLedger.Apply(state, stop, 7, 2);
        _ = await Assert.That(paused.Ranges!.Metadata.Policy.Paused).IsTrue();
        _ = await Assert.That(paused.Ranges.Metadata.Policy.Revision).IsEqualTo(7UL);
        _ = await Assert.That(proposal.Intent.Apply(paused, 8).Ranges!.Metadata.Placement.Pending).IsNull();
        _ = await Assert.That(RangePlacementWorker.Proposal(paused, 2, report)).IsNull();
        var draining = RangeDecisionLedger.Apply(accepted, stop with { ExpectedRevision = 5 }, 7, 2);
        _ = await Assert.That(draining.Ranges!.Metadata.Placement.Pending).IsEqualTo(proposal.Intent.Intent);

        var resume = stop with { ExpectedRevision = 7, Policy = policy with { Revision = 7 } };
        var resumed = RangeDecisionLedger.Apply(paused, resume, 8, 3);
        _ = await Assert.That(resumed.Ranges!.Metadata.Policy.Paused).IsFalse();
        trace.State = resumed;
        for (var i = 0; i < 2; i++)
            _ = await Assert.That(trace.Observe(trace.Next(), 3)).IsNull();
        var fresh = trace.Report(trace.Next(), 3);
        _ = await Assert.That(RangePlacementWorker.Proposal(resumed, 3, fresh)?.Intent).IsNotNull();
        _ = await Assert.That(RangePlacementFence.Fresh(trace.Clock, RangePlacementFence.OldestSample(samples))).IsFalse();
    }

    /// <summary>Checks that administrative snapshot binds cluster revision and one policy class.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task SnapshotBindsRevisionAndPolicy()
    {
        var state = new Trace().State;
        var edit = new PlacementPolicy(state, "Unknown") { IsObserveOnly = false, AllowsLeaderTransfers = true };
        _ = await Assert.That(state.Ranges!.Metadata.Policy.ObserveOnly).IsTrue();
        _ = await Assert.That(Prepare(state with { ClusterId = Guid.NewGuid() })).IsNull();
        edit.MaxConcurrentTransfers = 0;
        _ = await Assert.That(Prepare(state)).IsNull();
        edit.MaxConcurrentTransfers = 1;
        var next = RangeDecisionLedger.Apply(state, Prepare(state)!, 6, 3);
        _ = await Assert.That(Prepare(next)).IsNull();
        var effective = new PlacementPolicy(next, "Unknown");
        _ = await Assert.That(effective.PolicyRevision).IsEqualTo(6UL);
        _ = await Assert.That(effective.CatalogRevision).IsEqualTo(6UL);
        _ = await Assert.That(effective.IsObserveOnly).IsFalse();
        foreach (var kind in Enum.GetValues<RangePlacementKind>())
            _ = await Assert.That(next.Ranges!.Metadata.Policy.Execution.Allows(kind)).IsEqualTo(kind == RangePlacementKind.Leader);

        RangeCatalogCommand? Prepare(CatalogCheckpoint checkpoint)
        {
            _ = Squirix.Server.Node.Services.PlacementEdit.From(edit.ToRequest()).Prepare(checkpoint, out var update);
            return update;
        }
    }
}
