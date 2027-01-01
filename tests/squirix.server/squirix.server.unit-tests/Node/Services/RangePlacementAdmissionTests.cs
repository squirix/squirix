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

    /// <summary>Two promotions preserve the voting index across both elections. A partial demand window must not authorize the return.</summary>
    [Test]
    public async Task LeadershipRoundTripAfterTwoMoves()
    {
        var trace = new RangePlannerTrace.Trace(observeOnly: false, leader: true, spare: true);
        trace.AddFifthHost();
        var membership = trace.State.Membership!;
        var ranges = trace.State.Ranges!;

        // Forty requests in ten seconds meet this throughput budget but fall short of the sample minimum.
        var state = Configure(trace.State, Control with { ControlRequestsPerSecond = 3 });
        trace.State = state with { Ranges = ranges with { Metadata = state.Ranges!.Metadata with { Policy = ranges.Metadata.Policy } } };
        Move(trace, "b", "d", 3);
        Move(trace, "c", "e", 5);
        var group = RangePlannerTrace.Group;
        trace.State.Validate();
        _ = await Assert.That(RangeDecisionLedger.Configuration(trace.State, group)).IsEqualTo(7UL);
        var forward = Request("d", 7);
        var first = await Assert.That(TransferLeadershipCommand.PlanTransfer(trace.State, forward, Observe(trace, "a", 7), trace.Clock)).IsNotNull();
        _ = await Assert.That(first.SourceNode).IsEqualTo("a");
        Complete(trace, first);
        trace.Clock.Advance(TimeSpan.FromSeconds(first.CooldownSeconds));

        var reverse = Request("a", 8);
        var partial = Observe(trace, "d", 8);
        var demand = partial[0].Demand;
        partial[0] = partial[0] with { Demand = SparseWindow(demand) };
        _ = await Assert.That(RangeObservationSet.Valid(trace.State, partial, trace.Clock)).IsTrue();
        _ = await Assert.That(TransferLeadershipCommand.PlanTransfer(trace.State, reverse, partial, trace.Clock)).IsNull();
        var full = Observe(trace, "d", 8);
        full[0] = full[0] with { Demand = full[0].Demand with { Rows = [] } };
        _ = await Assert.That(TransferLeadershipCommand.PlanTransfer(trace.State, reverse, full, trace.Clock)).IsNotNull();
        full[0] = full[0] with { Demand = full[0].Demand with { Complete = false } };
        _ = await Assert.That(TransferLeadershipCommand.PlanTransfer(trace.State, reverse, full, trace.Clock)).IsNull();
        full[0] = full[0] with { Demand = full[0].Demand with { Complete = true } };
        full[3] = full[3] with { Demand = full[3].Demand with { Rows = demand.Rows } };
        var back = await Assert.That(TransferLeadershipCommand.PlanTransfer(trace.State, reverse, full, trace.Clock)).IsNotNull();
        _ = await Assert.That(Check(trace.State, back, partial, trace.Clock)).IsEqualTo(Veto.Missing);
        _ = await Assert.That(back.SourceNode).IsEqualTo("d");
        Complete(trace, back);
        trace.State.Validate();
        var history = trace.State.Ranges.Metadata.Transfers;
        _ = await Assert.That(history.Length).IsEqualTo(2);
        _ = await Assert.That(history[0].Outcome).IsEqualTo(new RangeLeadershipOutcome(RangeLeadershipResult.Elected, "d", 8, 7));
        _ = await Assert.That(history[1].Outcome).IsEqualTo(new RangeLeadershipOutcome(RangeLeadershipResult.Elected, "a", 9, 7));
        return;

        TransferLeadershipRequest Request(string target, ulong term)
        {
            return new TransferLeadershipRequest
            {
                ClusterId = trace.State.ClusterId,
                GroupId = group,
                OperationId = Guid.NewGuid(),
                Target = new NodeReference { NodeId = target, Incarnation = membership.FindNode(target)!.Incarnation },
                ExpectedTerm = term,
                ExpectedVotingConfigurationIndex = 7,
            };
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
        samples[0] = samples[0] with { Demand = samples[0].Demand with { Rows = [] } };
        _ = await Assert.That(Check(state, plan, samples, trace.Clock)).IsEqualTo(Veto.Idle);
        _ = await Assert.That(Check(state, plan with { Manual = null }, samples, trace.Clock)).IsEqualTo(Veto.Missing);
        _ = await Assert.That(TransferLeadershipCommand.PlanTransfer(state, observed, samples, trace.Clock)).IsNull();
        _ = await Assert.That(TransferLeadershipCommand.PlanTransfer(state, request, samples, trace.Clock)).IsNotNull();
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

    private static RangeDemandWindow SparseWindow(RangeDemandWindow demand)
    {
        var histogram = new long[256];
        histogram[80] = 40;
        var row = demand.Rows[0] with
        {
            Writes = 40,
            Histogram = histogram,
            Keys = [new RangeDemandKey(42, 40, 0)],
            Bins = [new RangeLoadBin(42, 42, 0, 40, 6L << 20, 157287)],
        };
        return demand with { Rows = [row] };
    }

    private static void Move(RangePlannerTrace.Trace trace, string from, string to, ulong commit)
    {
        var revision = trace.State.Revision;
        var membership = trace.State.Membership!;
        var id = Guid.NewGuid();
        var owner = RangePlannerTrace.Group;
        var groups = trace.State.Groups!.AssignLearner(new CatalogLearnerPlan(id, owner, to, from), membership, revision + 1)
                          .RecordLearnerProof(new CatalogLearnerProof(owner, id, 7, commit), membership, revision + 2)
                          .RecordLearnerPromotion(new CatalogLearnerPromotion(owner, id, commit + 2, 7), membership, revision + 3);
        trace.State = trace.State with { Groups = groups, Revision = revision + 3 };
    }

    private static RangeObservation[] Observe(RangePlannerTrace.Trace trace, string leader, ulong term)
    {
        var samples = trace.MemoryWindow();
        var empty = samples[3];
        samples[3] = samples[1] with { Node = "d" };
        var last = samples[2] with { Node = "e" };
        samples[1] = empty with { Node = "b" };
        samples[2] = empty with { Node = "c" };
        RangeObservation[] all = [.. samples, last];
        foreach (var slot in new[] { 0, 3, 4 })
        {
            var resources = all[slot].Resources;
            all[slot] = all[slot] with { Resources = resources with { Groups = [resources.Groups[0] with { LeaderId = leader, Term = term }] } };
        }

        return all;
    }

    private static void Complete(RangePlannerTrace.Trace trace, RangePlacementIntent plan)
    {
        var current = trace.State;
        var queue = current.Ranges!.Metadata.Placement;
        var pending = new RangePlacementIntentCommand(current.Revision, plan, AfterCooldown: queue.CompletedAt).Apply(current, current.Revision + 1);
        var outcome = new RangeLeadershipOutcome(RangeLeadershipResult.Elected, plan.Target, plan.LeaderTerm + 1, 7);
        trace.State = new RangePlacementIntentCommand(pending.Revision, plan, true, Leadership: outcome).Apply(pending, pending.Revision + 1);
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
