using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.Node.Services.RangePlacementAdmission;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks range placement admission.</summary>
public sealed class RangePlacementAdmissionTests
{
    private static readonly RangeForegroundBudget Control = new(16L << 20, 1L << 20, 600000, 10);

    /// <summary>Checks that breach breaks consecutive healthy execution windows.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task BreachBreaksHealthyStreak()
    {
        var trace = new RangePlannerTrace.Trace(observeOnly: false, spare: true);
        var state = Configure(trace.State, Control);
        var planner = new RangeAdaptivePlanner(trace.Clock);
        _ = planner.Observe(state, 2, trace.MemoryWindow(), true);
        var bad = trace.MemoryWindow();
        var demand = bad[0].Demand;
        bad[0] = bad[0] with { Demand = demand with { Rows = [demand.Rows[0] with { Ambiguous = 1 }] } };
        var blocked = planner.Observe(state, 2, bad, true);
        _ = await Assert.That(blocked.Admission).IsEqualTo(Veto.Foreground);
        for (var i = 0; i < 2; i++)
            _ = await Assert.That(planner.Observe(state, 2, trace.MemoryWindow(), true).Choice).IsNull();
        var recovered = planner.Observe(state, 2, trace.MemoryWindow(), true);
        _ = await Assert.That(recovered.Choice?.Kind).IsEqualTo(RangePlacementKind.Replica);
    }

    /// <summary>Checks that admits measured replica move after budget round trip.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task BudgetRoundTripAllowsMeasuredMove()
    {
        var (trace, state, move, samples) = Candidate();
        _ = await Assert.That(move.Kind).IsEqualTo(RangePlacementKind.Replica);
        _ = await Assert.That(move.ReplicatedBytes).IsEqualTo(24L << 20);
        var packed = RangeCatalogCodec.Pack(state.Ranges!, [], int.MaxValue);
        var restored = RangeCatalogCodec.Read(packed, 1, state.Revision, out var consumed);
        _ = await Assert.That(consumed).IsEqualTo(packed.Length);
        _ = await Assert.That(restored.Metadata.Budget!.Hosts[3].Foreground).IsEqualTo(Control);
        _ = await Assert.That(Check(state with { Ranges = restored }, move, samples, trace.Clock)).IsEqualTo(Veto.None);
        _ = await Assert.That(Check(state, move, samples[..^1], trace.Clock)).IsEqualTo(Veto.Missing);
        trace.Clock.Advance(RangeSamplingPolicy.MaximumAge + TimeSpan.FromSeconds(1));
        _ = await Assert.That(Check(state, move, samples, trace.Clock)).IsEqualTo(Veto.Missing);
    }

    /// <summary>Checks that counts actual writes and foreground even on an idle learner.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task IdleLearnerStillCountsTraffic()
    {
        var (trace, state, move, windows) = Candidate();
        var host = windows[3].Resources;

        _ = await Assert.That(With(host with { DiskBytes = 150L << 20, CatalogDiskBytes = 150L << 20 })).IsEqualTo(Veto.Disk);
        _ = await Assert.That(With(host with { DiskBytes = -1, CatalogDiskBytes = -1 })).IsEqualTo(Veto.Missing);
        _ = await Assert.That(With(host with { NetworkBytes = 160L << 20, CatalogNetworkBytes = 160L << 20 })).IsEqualTo(Veto.Network);
        _ = await Assert.That(With(host with { CpuTicks = host.WindowTicks })).IsEqualTo(Veto.Cpu);
        _ = await Assert.That(With(host with { FlushTicks = 10000, CatalogFlushTicks = 10000 })).IsEqualTo(Veto.Flush);
        _ = await Assert.That(With(host with { ResidentBytes = 900L << 20 })).IsEqualTo(Veto.Memory);
        _ = await Assert.That(With(host)).IsEqualTo(Veto.None);
        windows[1] = windows[1] with { Storage = null };
        _ = await Assert.That(With(host)).IsEqualTo(Veto.Missing);
        return;

        Veto With(RangeHostResources sample)
        {
            windows[3] = windows[3] with { Resources = sample };
            return Check(state, move, windows, trace.Clock);
        }
    }

    /// <summary>Checks that requires pinned control and successful foreground.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task NeedsPinnedControlAndForeground()
    {
        var (trace, state, move, windows) = Candidate();

        _ = await Assert.That(With(null)).IsEqualTo(Veto.Missing);
        _ = await Assert.That(With(Control with { ControlP99Ticks = 500000 })).IsEqualTo(Veto.Latency);
        _ = await Assert.That(With(Control with { ControlRequestsPerSecond = 11 })).IsEqualTo(Veto.Throughput);
        _ = await Assert.That(With(Control with { DiskBytesPerSecond = 9L << 20 })).IsEqualTo(Veto.Disk);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(state, static input => Configure(input, Control with { DiskBytesPerSecond = 0 }).Validate());
        var demand = windows[0].Demand;
        windows[0] = windows[0] with { Demand = demand with { Rows = [demand.Rows[0] with { Ambiguous = 1 }] } };
        _ = await Assert.That(Check(state, move, windows, trace.Clock)).IsEqualTo(Veto.Foreground);
        return;

        Veto With(RangeForegroundBudget? budget)
        {
            return Check(Configure(state, budget), move, windows, trace.Clock);
        }
    }

    /// <summary>Checks that rejects lag only above two seconds.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectsLagOnlyAboveTwoSeconds()
    {
        var (trace, state, move, windows) = Candidate();
        var host = windows[1].Resources;

        _ = await Assert.That(With(2 * TimeSpan.TicksPerSecond)).IsEqualTo(Veto.None);
        _ = await Assert.That(With((2 * TimeSpan.TicksPerSecond) + 1)).IsEqualTo(Veto.Lag);
        return;

        Veto With(long ticks)
        {
            windows[1] = windows[1] with { Resources = host with { Groups = [host.Groups[0] with { LagTicks = ticks, LagEntries = 1 }] } };
            return Check(state, move, windows, trace.Clock);
        }
    }

    /// <summary>Only a fresh cut with a caught-up preferred voter can admit a manual election.</summary>
    [Test]
    public async Task ManualElectionRequiresCaughtUpTarget()
    {
        var trace = new RangePlannerTrace.Trace(observeOnly: false, leader: true);
        var state = Configure(trace.State, Control);
        var ranges = state.Ranges!;
        var metadata = ranges.Metadata with { Policy = trace.State.Ranges!.Metadata.Policy, Transfers = [] };
        state = state with { Ranges = ranges with { Metadata = metadata } };
        var group = RangePlannerTrace.Group;
        var request = new TransferLeadershipRequest
        {
            ClusterId = state.ClusterId,
            GroupId = group,
            OperationId = Guid.NewGuid(),
            Target = new NodeReference { NodeId = "b", Incarnation = state.Membership!.FindNode("b")!.Incarnation },
            ExpectedTerm = 7,
            ExpectedVotingConfigurationIndex = RangeDecisionLedger.Configuration(state, group),
        };
        var samples = trace.MemoryWindow();
        var plan = TransferLeadershipCommand.PlanTransfer(state, request, samples, trace.Clock);
        _ = await Assert.That(plan?.SourceNode).IsEqualTo("a");
        _ = await Assert.That(plan!.Manual!.OperationId).IsEqualTo(request.OperationId);
        var observed = new TransferLeadershipRequest
        {
            ClusterId = state.ClusterId,
            GroupId = group,
            Target = request.Target,
            ExpectedVotingConfigurationIndex = request.ExpectedVotingConfigurationIndex,
        };
        var resolved = TransferLeadershipCommand.PlanTransfer(state, observed, samples, trace.Clock);
        _ = await Assert.That(resolved?.LeaderTerm).IsEqualTo(7UL);
        var host = samples[1].Resources;
        samples[1] = samples[1] with { Resources = host with { Groups = [host.Groups[0] with { LagEntries = 1 }] } };
        _ = await Assert.That(TransferLeadershipCommand.PlanTransfer(state, request, samples, trace.Clock)).IsNull();
    }

    /// <summary>Allow telemetry to warm up, then stop after the cold threshold or sustained missing data.</summary>
    [Test]
    public async Task EvaluationHasBoundedSampling()
    {
        var trace = new RangePlannerTrace.Trace(observeOnly: false, spare: true);
        var original = Configure(trace.State, Control);
        var ranges = original.Ranges!;
        var state = original with { Ranges = ranges with { Metadata = ranges.Metadata with { Evaluations = [] } } };
        var request = new PlacementEvaluation(Guid.NewGuid(), Guid.NewGuid(), state.Revision, ranges.Metadata.Policy.Revision);
        var pending = request.Apply(state, state.Revision + 1, 2);
        var claim = pending.Ranges!.Metadata.PendingEvaluation!;
        trace.State = pending;
        var planner = new RangeAdaptivePlanner(trace.Clock);
        var evaluation = new EvaluationDecision();
        var missing = planner.Observe(pending, 2, [], true);
        var stalled = new EvaluationDecision();
        for (var i = 0; i < 2; i++)
        {
            _ = await Assert.That(evaluation.Observe(pending, claim, missing, null, trace.Clock)).IsEqualTo(claim);
            _ = await Assert.That(stalled.Observe(pending, claim, missing, null, trace.Clock)).IsEqualTo(claim);
        }

        _ = await Assert.That(stalled.Observe(pending, claim, missing, null, trace.Clock).Result).IsEqualTo(EvaluationResult.Missing);
        for (var window = 1; window <= 12; window++)
        {
            var samples = trace.MemoryWindow();
            var report = planner.Observe(pending, 2, samples, true) with { Choice = null };
            var result = evaluation.Observe(pending, claim, report, samples, trace.Clock);
            _ = await Assert.That(result.Result).IsEqualTo(window == 12 ? EvaluationResult.NoAction : EvaluationResult.Pending);
        }
    }

    /// <summary>A claim invalidates previous samples and cannot inherit an old hot streak.</summary>
    [Test]
    public async Task EvaluationNeedsFreshEvidence()
    {
        var trace = new RangePlannerTrace.Trace(observeOnly: false, spare: true);
        var original = Configure(trace.State, Control);
        var ranges = original.Ranges!;
        var state = original with { Ranges = ranges with { Metadata = ranges.Metadata with { Evaluations = [] } } };
        var planner = new RangeAdaptivePlanner(trace.Clock);
        _ = planner.Observe(state, 2, trace.MemoryWindow(), true);
        var previous = trace.MemoryWindow();
        _ = planner.Observe(state, 2, previous, true);
        var request = new PlacementEvaluation(Guid.NewGuid(), Guid.NewGuid(), state.Revision, ranges.Metadata.Policy.Revision);
        var pending = request.Apply(state, state.Revision + 1, 2);
        var claim = pending.Ranges!.Metadata.PendingEvaluation!;
        _ = await Assert.That(RangeObservationSet.Valid(pending, previous, trace.Clock)).IsFalse();
        trace.State = pending;
        var samples = trace.MemoryWindow();
        var report = planner.Observe(pending, 2, samples, true);
        var decision = EvaluationDecision.From(pending, claim, report, samples, trace.Clock);
        _ = await Assert.That(decision.Result).IsEqualTo(EvaluationResult.NoAction);
        var evaluation = new EvaluationDecision();
        _ = await Assert.That(evaluation.Observe(pending, claim, report, samples, trace.Clock)).IsEqualTo(claim);
        var repeated = planner.Observe(pending, 2, samples, true);
        _ = await Assert.That(EvaluationDecision.From(pending, claim, repeated, samples, trace.Clock).Result).IsEqualTo(EvaluationResult.Waiting);
        _ = await Assert.That(evaluation.Observe(pending, claim, repeated, samples, trace.Clock)).IsEqualTo(claim);
        var second = trace.MemoryWindow();
        var next = planner.Observe(pending, 2, second, true);
        _ = await Assert.That(evaluation.Observe(pending, claim, next, second, trace.Clock)).IsEqualTo(claim);
        var hot = trace.MemoryWindow();
        var eligible = planner.Observe(pending, 2, hot, true);
        var proposal = evaluation.Observe(pending, claim, eligible, hot, trace.Clock);
        _ = await Assert.That(proposal.Result).IsEqualTo(EvaluationResult.Proposed);
        _ = await Assert.That(proposal.Plan!.EvaluationId).IsEqualTo(claim.OperationId);
        trace.Clock.Advance(RangeSamplingPolicy.MaximumAge);
        var stale = EvaluationDecision.From(pending, claim, eligible, hot, trace.Clock);
        _ = await Assert.That(stale.Result).IsEqualTo(EvaluationResult.AdmissionVeto);
    }

    private static (RangePlannerTrace.Trace Trace, CatalogCheckpoint State, RangePlacementIntent Intent, RangeObservation[] Samples) Candidate()
    {
        var trace = new RangePlannerTrace.Trace(observeOnly: false, spare: true);
        var state = Configure(trace.State, Control);
        state.Validate();
        var planner = new RangeAdaptivePlanner(trace.Clock);
        _ = planner.Observe(state, 2, trace.MemoryWindow());
        _ = planner.Observe(state, 2, trace.MemoryWindow());
        var windows = trace.MemoryWindow();
        var choice = planner.Observe(state, 2, windows).Choice ?? MissingRecommendation();
        return (trace, state, choice, windows);
    }

    private static CatalogCheckpoint Configure(CatalogCheckpoint state, RangeForegroundBudget? control)
    {
        var ranges = state.Ranges!;
        var metadata = ranges.Metadata;
        var budget = metadata.Budget!;
        var hosts = budget.Hosts.ToBuilder();
        for (var i = 0; i < hosts.Count; i++)
            hosts[i] = hosts[i] with { Foreground = control };
        var policy = metadata.Policy with { Execution = new RangePlacementExecution(false, true, false, false, false) };
        var next = metadata with { Budget = budget with { Hosts = hosts.ToImmutable() }, Policy = policy };
        return state with { Ranges = ranges with { Metadata = next } };
    }

    private static RangePlacementIntent MissingRecommendation() => throw new InvalidOperationException("Expected a replica recommendation.");
}
