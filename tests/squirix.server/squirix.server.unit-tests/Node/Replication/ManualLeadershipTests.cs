using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Replication.RangePlacementIntentTests;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks durable manual leadership transfers.</summary>
public sealed class ManualLeadershipTests
{
    /// <summary>Charge the encoded history and leave space to record the election outcome.</summary>
    /// <param name="extra">Bytes beyond the last admissible history size.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    public async Task ReservesElectionOutcomeBytes(int extra)
    {
        var (original, _) = PlacementSetup.Create();
        var state = EnableTransfers(original);
        var plan = ManualPlan(state);
        var prior = new LeadershipReceipt(ManualPlan(state) with { Target = string.Empty }, 1, 2, Winner);
        var next = new LeadershipReceipt(plan, state.Revision + 1);
        var context = RangeCatalogJsonContext.Default.Transfers;
        var size = (256 * 1024) - 2048 + extra;

        // Pad only the historical record to isolate byte accounting from node admission.
        var padding = size - JsonSerializer.SerializeToUtf8Bytes([prior, next], context).Length;
        prior = prior with { Plan = prior.Plan with { Target = new string('a', padding) } };
        var metadata = state.Ranges!.Metadata with { Transfers = [prior] };
        var accepted = LeadershipReceipt.TryRecord(state, plan, next.Accepted, null, ref metadata);
        _ = await Assert.That(accepted).IsEqualTo(extra == 0);
        _ = await Assert.That(metadata.Transfers.Length).IsEqualTo(extra == 0 ? 2 : 1);
        _ = await Assert.That(metadata.Transfers[0]).IsEqualTo(prior);
        if (accepted)
            _ = await Assert.That(JsonSerializer.SerializeToUtf8Bytes(metadata.Transfers, context).Length).IsEqualTo(size);
    }

    /// <summary>Reconcile a committed offer after failover and preserve the result past queue turnover.</summary>
    /// <param name="winner">Observed leader.</param>
    /// <param name="term">Observed term after the election budget.</param>
    /// <param name="stage">Expected retained stage.</param>
    /// <param name="token">Cancels the scenario.</param>
    [Test]
    [Arguments("bravo", 3, "Elected")]
    [Arguments("charlie", 3, "DifferentWinner")]
    [Arguments("alpha", 2, "TimedOut")]
    public async Task ManualElectionSurvivesQueueTurnover(string winner, int term, string stage, CancellationToken token)
    {
        var (original, genesis) = PlacementSetup.Create();
        var state = EnableTransfers(original);
        var plan = ManualPlan(state);
        var edit = Transfer(state, plan);
        _ = await Assert.That(edit.Prepare(original, out _)!.Code).IsEqualTo(CommandCode.CapabilityUnavailable);
        _ = await Assert.That(edit.Prepare(state, out _)).IsNull();
        var pending = PlacementSetup.Restore(PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, plan)));
        var accepted = edit.Prepare(pending, out _)!.Operation!;
        _ = await Assert.That(accepted.Status).IsEqualTo(OperationState.Accepted);
        _ = await Assert.That(Transfer(state, plan with { LeaderTerm = 4 }).Prepare(pending, out _)!.Code).IsEqualTo(CommandCode.OperationConflict);
        var clock = new FakeTimeProvider();
        var driver = new RangeLeadershipDriver(clock);
        RangeLeadershipDriver.Observation observed = new("alpha", 2, 1);
        _ = await Assert.That(await driver.NextAsync(pending, plan, ProbeAsync, token)).IsNull();
        clock.Advance(TimeSpan.FromSeconds(31));
        observed = new RangeLeadershipDriver.Observation(winner, ulong.CreateChecked(term), 1);
        var close = await driver.NextAsync(pending, plan, ProbeAsync, token);
        _ = await Assert.That(close!.Operation).IsEqualTo(CatalogOperation.TransferLeadership);
        var closed = PlacementSetup.Restore(PlacementSetup.Replay(pending, genesis, close.Intent!));
        pending.ValidateSuccessor(closed);
        await ClusterEventLogTests.AssertProgressAsync(pending, plan.Manual!.OperationId);
        await ClusterEventLogTests.AssertProgressAsync(closed, plan.Manual.OperationId);
        var replacement = PlacementSetup.Replay(closed, genesis, new RangePlacementIntentCommand(closed.Revision, Move, AfterCooldown: closed.Revision));
        var restored = PlacementSetup.Restore(PlacementSetup.Replay(replacement, genesis, new RangePlacementIntentCommand(replacement.Revision, Move, true, Leadership: Winner)));
        _ = await Assert.That(restored.Ranges!.Metadata.Placement.Completed).IsEqualTo(Move);
        var retry = edit.Prepare(restored, out _)!;
        _ = await Assert.That(retry.IsSuccess).IsEqualTo(string.Equals(winner, "bravo", StringComparison.Ordinal));
        _ = await Assert.That(retry.Operation!.OperationRef).IsEqualTo(accepted.OperationRef);
        _ = await Assert.That(retry.Operation.TerminalRevision).IsEqualTo(closed.Revision);
        _ = await Assert.That(retry.Operation.Stage).IsEqualTo(stage);
        _ = await Assert.That(retry.Operation.WinnerNodeId).IsEqualTo(winner);
        _ = await Assert.That(retry.Operation.ElectionTerm).IsEqualTo(ulong.CreateChecked(term));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(restored, static item => item.ValidateSuccessor(EnableTransfers(item) with { Revision = item.Revision + 1 }));
        return;

        Task<RangeLeadershipDriver.Observation?> ProbeAsync(CatalogCheckpoint snapshot, RangePlacementIntent intent, bool request, CancellationToken ct)
        {
            _ = snapshot;
            _ = intent;
            _ = request;
            ct.ThrowIfCancellationRequested();
            return Task.FromResult<RangeLeadershipDriver.Observation?>(observed);
        }
    }

    /// <summary>Reject a conflicting admission, a missing binding and a changed result during recovery.</summary>
    [Test]
    public async Task CompetingProposalsCannotReplaceEvidence()
    {
        var (original, genesis) = PlacementSetup.Create();
        var state = EnableTransfers(original);
        var plan = ManualPlan(state);
        var accept = new RangePlacementIntentCommand(state.Revision, plan);
        var pending = PlacementSetup.Replay(state, genesis, accept);
        var duplicate = PlacementSetup.Replay(pending, genesis, accept with { Intent = plan with { Id = Guid.NewGuid() } });
        _ = await Assert.That(duplicate.Ranges!.Metadata.Transfers.Length).IsEqualTo(1);
        _ = await Assert.That(duplicate.Ranges.Metadata.Placement.Pending).IsEqualTo(plan);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(pending, static item => EnableTransfers(item).Validate());

        var close = new RangePlacementIntentCommand(duplicate.Revision, plan, true, Leadership: Winner);
        var closed = PlacementSetup.Replay(duplicate, genesis, close);
        var other = new RangeLeadershipOutcome(RangeLeadershipResult.DifferentWinner, "charlie", Winner.Term, 1);
        var changed = PlacementSetup.Replay(duplicate, genesis, close with { Leadership = other });
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((closed, changed), static pair =>
            LeadershipReceipt.ValidateSuccessor(pair.closed.Ranges!.Metadata.Transfers, pair.changed.Ranges!.Metadata.Transfers, pair.closed.Revision));
        var retry = accept with { ExpectedRevision = closed.Revision, Intent = plan with { Id = Guid.NewGuid() }, AfterCooldown = closed.Revision };
        _ = await Assert.That(PlacementSetup.Replay(closed, genesis, retry).Ranges!.Metadata.Placement.Pending).IsNull();
    }

    /// <summary>History and its format marker must agree in both directions.</summary>
    [Test]
    public async Task LegacyCatalogCannotAcquireOrLoseHistory()
    {
        var (state, _) = PlacementSetup.Create();
        var legacy = RangeCatalogCodec.Pack(state.Ranges!, [], int.MaxValue);
        var enabled = RangeCatalogCodec.Pack(EnableTransfers(state).Ranges!, [], int.MaxValue);
        _ = await Assert.That(legacy[5]).IsEqualTo(byte.CreateChecked(1));
        _ = await Assert.That(enabled[5]).IsEqualTo(byte.CreateChecked(2));
        legacy[5] = 2;
        enabled[5] = 1;
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(legacy, static bytes => RangeCatalogCodec.Read(bytes, 1, 4, out _));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(enabled, static bytes => RangeCatalogCodec.Read(bytes, 1, 4, out _));
    }

    /// <summary>The reducer verifies incarnation and configuration again after preflight.</summary>
    [Test]
    public async Task StaleTargetCannotAcquirePendingSlot()
    {
        var (original, genesis) = PlacementSetup.Create();
        var state = EnableTransfers(original);
        var plan = ManualPlan(state);
        var stale = plan with { Manual = plan.Manual! with { TargetIncarnation = Guid.NewGuid() } };
        _ = await Assert.That(Transfer(state, stale).Prepare(state, out _)!.Code).IsEqualTo(CommandCode.InvalidAdmission);
        var command = new RangePlacementIntentCommand(state.Revision, stale);
        _ = await Assert.That(PlacementSetup.Replay(state, genesis, command).Ranges!.Metadata.Transfers.IsEmpty).IsTrue();
        var changed = plan with { Manual = plan.Manual with { Configuration = 2 } };
        var refused = PlacementSetup.Replay(state, genesis, command with { Intent = changed });
        _ = await Assert.That(refused.Ranges!.Metadata.Transfers.IsEmpty).IsTrue();
        _ = await Assert.That(refused.Ranges.Metadata.Placement.Pending).IsNull();
    }

    /// <summary>A preflight is read-only and binds the candidate incarnation in both directions.</summary>
    [Test]
    public async Task PreflightBindsCandidate()
    {
        var request = new RangeLeadershipFrame
        {
            Cluster = Guid.NewGuid(),
            Intent = Group,
            Candidate = Guid.NewGuid(),
            Revision = 4,
            Configuration = 1,
            Probe = Guid.NewGuid(),
        };
        var decoded = RangeLeadershipFrame.Parser.ParseFrom(request.ToByteArray());
        var reply = decoded.Reply(2).ToByteArray();
        _ = await Assert.That(request.Matches(RangeLeadershipFrame.Parser.ParseFrom(reply))).IsTrue();
        reply[^1] ^= 1;
        _ = await Assert.That(request.Matches(RangeLeadershipFrame.Parser.ParseFrom(reply))).IsFalse();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(reply, static bytes => RangeLeadershipFrame.Parser.ParseFrom(bytes.AsSpan()[..^1]));
    }

    /// <summary>Full history permits completion and retry but never reuses a key.</summary>
    [Test]
    public async Task TransferHistoryReservesCompletion()
    {
        var (original, genesis) = PlacementSetup.Create();
        var state = EnableTransfers(original);
        var first = ManualPlan(state);
        for (var i = 0; i < LeadershipReceipt.Limit; i++)
        {
            var plan = i == 0 ? first : ManualPlan(state);
            var accept = new RangePlacementIntentCommand(state.Revision, plan, AfterCooldown: state.Ranges!.Metadata.Placement.CompletedAt);
            var pending = accept.Apply(state, state.Revision + 1);
            if (i == 1)
                _ = PlacementSetup.Restore(pending);
            state = new RangePlacementIntentCommand(pending.Revision, plan, true, Leadership: Winner).Apply(pending, pending.Revision + 1);
        }

        var restored = PlacementSetup.Restore(state);
        _ = await Assert.That(restored.Ranges!.Metadata.Transfers.Length).IsEqualTo(LeadershipReceipt.Limit);
        var extra = ManualPlan(state);
        _ = await Assert.That(Transfer(restored, extra).Prepare(restored, out _)!.Code).IsEqualTo(CommandCode.HistoryFull);
        var command = new RangePlacementIntentCommand(state.Revision, extra, AfterCooldown: state.Revision);
        _ = await Assert.That(PlacementSetup.Replay(restored, genesis, command).Ranges!.Metadata.Placement.Pending).IsNull();
        var retry = Transfer(restored, first).Prepare(restored, out _)!;
        _ = await Assert.That(retry.Code).IsEqualTo(CommandCode.Completed);
        var query = new PageQuery { OperationKey = OperationKey.Decode(retry.Operation!.OperationRef) };
        var lookup = ClusterOperationReader.Read(restored, query, CancellationToken.None);
        _ = await Assert.That(lookup.Operation!.AcceptedRevision).IsEqualTo(original.Revision + 1);
        _ = await Assert.That(lookup.Operation.TerminalRevision).IsEqualTo(original.Revision + 2);
    }

    private static CatalogCheckpoint EnableTransfers(CatalogCheckpoint state) =>
        state with { Ranges = state.Ranges! with { Metadata = state.Ranges.Metadata with { Transfers = [] } } };

    private static RangePlacementIntent ManualPlan(CatalogCheckpoint state) => Move with
    {
        Id = Guid.NewGuid(),
        Range = Guid.Empty,
        CooldownSeconds = 30,
        Manual = new ManualLeadership(Guid.NewGuid(), state.Membership!.FindNode("alpha")!.Incarnation, state.Membership.FindNode("bravo")!.Incarnation, 1),
    };

    private static TransferLeadershipCommand Transfer(CatalogCheckpoint state, RangePlacementIntent plan) => new(new TransferLeadershipRequest
    {
        ClusterId = state.ClusterId,
        OperationId = plan.Manual!.OperationId,
        GroupId = Group,
        ExpectedTerm = plan.LeaderTerm,
        ExpectedVotingConfigurationIndex = 1,
        Target = new NodeReference { NodeId = plan.Target, Incarnation = plan.Manual.TargetIncarnation },
    });
}
