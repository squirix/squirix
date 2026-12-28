using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Replication.RangePlacementIntentTests;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises the claim and result boundaries independently of local planner timing.</summary>
public sealed class PlacementEvaluationTests
{
    /// <summary>Charge the encoded history and leave space to record the planner decision.</summary>
    /// <param name="extra">Bytes beyond the last admissible history size.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    public async Task ReservesPlannerDecisionBytes(int extra)
    {
        var (original, _) = PlacementSetup.Create();
        var state = Enable(original);
        _ = Request(state).Prepare(state, out var command);
        var claim = command!.Evaluation!;
        var next = claim with { Accepted = state.Revision + 1, Term = 2 };
        var prior = new PlacementEvaluation(Guid.NewGuid(), Guid.NewGuid(), 1, 1, 2, 1, EvaluationResult.Proposed, Move with { Target = string.Empty }, 3);
        var context = RangeCatalogJsonContext.Default.Evaluations;
        var size = (256 * 1024) - 4096 + extra;

        // Pad only the historical record to isolate byte accounting from node admission.
        var padding = size - JsonSerializer.SerializeToUtf8Bytes([prior, next], context).Length;
        prior = prior with { Plan = prior.Plan! with { Target = new string('a', padding) } };
        var ranges = state.Ranges!;
        state = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Evaluations = [prior] } } };
        var result = claim.Apply(state, next.Accepted, next.Term);
        var history = result.Ranges!.Metadata.Evaluations;
        _ = await Assert.That(history.Length).IsEqualTo(extra == 0 ? 2 : 1);
        _ = await Assert.That(history[0]).IsEqualTo(prior);
        _ = await Assert.That(result.Revision).IsEqualTo(extra == 0 ? next.Accepted : state.Revision);
        if (extra == 0)
            _ = await Assert.That(JsonSerializer.SerializeToUtf8Bytes(history, context).Length).IsEqualTo(size);
    }

    /// <summary>A competing attempt cannot score or publish against another claimant's identity.</summary>
    [Test]
    public async Task RecoveryRejectsLateResults()
    {
        var (original, genesis) = PlacementSetup.Create();
        var state = Enable(original);
        var edit = Request(state);
        _ = await Assert.That(edit.Prepare(original, out _)!.Code).IsEqualTo(CommandCode.CapabilityUnavailable);
        _ = await Assert.That(edit.Prepare(state, out var first)).IsNull();
        _ = await Assert.That(edit.Prepare(state, out var second)).IsNull();
        var pending = Replay(state, genesis, first!.Evaluation!, 2);
        var duplicate = Replay(pending, genesis, second!.Evaluation!, 2);
        var claim = duplicate.Ranges!.Metadata.PendingEvaluation!;
        _ = await Assert.That(claim.Attempt).IsEqualTo(first.Evaluation!.Attempt);
        _ = await Assert.That(duplicate.Ranges.Metadata.Evaluations.Length).IsEqualTo(1);
        _ = await Assert.That(Request(duplicate).Prepare(duplicate, out _)!.Code).IsEqualTo(CommandCode.PlacementBusy);
        var accepted = edit.Prepare(duplicate, out _)!.Operation!;
        _ = await Assert.That(accepted.AcceptedRevision).IsEqualTo(pending.Revision);
        var conflict = Request(duplicate, edit.Request.OperationId);
        _ = await Assert.That(conflict.Prepare(duplicate, out _)!.Code).IsEqualTo(CommandCode.OperationConflict);

        var lost = Replay(duplicate, genesis, claim with { Result = EvaluationResult.Unknown }, 3);
        await ClusterEventLogTests.AssertProgressAsync(pending, claim.OperationId);
        await ClusterEventLogTests.AssertProgressAsync(lost, claim.OperationId);
        var late = Replay(lost, genesis, Proposal(claim), 2);
        var retry = edit.Prepare(late, out _)!;
        _ = await Assert.That(retry.Code).IsEqualTo(CommandCode.Unknown);
        _ = await Assert.That(retry.Operation!.OperationRef).IsEqualTo(accepted.OperationRef);
        _ = await Assert.That(retry.Operation.TerminalRevision).IsEqualTo(lost.Revision);
        _ = await Assert.That(late.Ranges!.Metadata.Placement.Pending).IsNull();
        pending.ValidateSuccessor(late);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(late, static item => item.ValidateSuccessor(Enable(item) with { Revision = item.Revision + 1 }));
    }

    /// <summary>The proposed action and the result share one committed index.</summary>
    [Test]
    public async Task ProposalAndDecisionAreAtomic()
    {
        var (original, genesis) = PlacementSetup.Create();
        var state = Enable(original);
        var edit = Request(state);
        _ = await Assert.That(edit.Prepare(state, out var command)).IsNull();
        var pending = Replay(state, genesis, command!.Evaluation!, 2);
        var claim = pending.Ranges!.Metadata.PendingEvaluation!;
        var decision = Proposal(claim);
        var proposed = Replay(pending, genesis, decision, 2);
        var operation = edit.Resolve(proposed)!.Operation!;
        _ = await Assert.That(operation.Stage).IsEqualTo("Proposed");
        _ = await Assert.That(operation.TerminalRevision).IsEqualTo(proposed.Revision);
        var query = new PageQuery { OperationKey = OperationKey.Decode(operation.PlacementOperationRef) };
        var action = ClusterOperationReader.Read(proposed, query, CancellationToken.None).Operation!;
        _ = await Assert.That(action.OperationId).IsEqualTo(decision.Plan!.Id);
        _ = await Assert.That(action.AcceptedRevision).IsEqualTo(proposed.Revision);
        var close = new RangePlacementIntentCommand(proposed.Revision, decision.Plan, true, Leadership: Winner);
        var completed = PlacementSetup.Restore(PlacementSetup.Replay(proposed, genesis, close));
        _ = await Assert.That(completed.Ranges!.Metadata.Placement.Pending).IsNull();
        _ = await Assert.That(edit.Resolve(completed)!.Operation!.PlacementOperationRef).IsEqualTo(operation.PlacementOperationRef);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(completed, static item => Enable(item).Validate());
    }

    /// <summary>A stale or foreign decision cannot create a placement action.</summary>
    [Test]
    public async Task SupersededClaimCannotPropose()
    {
        var (original, genesis) = PlacementSetup.Create();
        var state = Enable(original);
        var edit = Request(state);
        _ = await Assert.That(edit.Prepare(state, out var command)).IsNull();
        var pending = Replay(state, genesis, command!.Evaluation!, 2);
        var claim = pending.Ranges!.Metadata.PendingEvaluation!;
        var wrong = Proposal(claim) with { Attempt = Guid.NewGuid() };
        var unchanged = Replay(pending, genesis, wrong, 2);
        var refused = Replay(unchanged, genesis, Proposal(claim), 2);
        _ = await Assert.That(refused.Ranges!.Metadata.PendingEvaluation).IsEqualTo(claim);
        _ = await Assert.That(refused.Ranges.Metadata.Placement.Pending).IsNull();
        var closed = Replay(refused, genesis, claim with { Result = EvaluationResult.Superseded }, 2);
        _ = await Assert.That(edit.Resolve(closed)!.Operation!.Reason).IsEqualTo("Superseded");
    }

    /// <summary>No-action decisions survive saturation and cannot be overwritten by a retry.</summary>
    [Test]
    public async Task RetainsNoActionAtCapacity()
    {
        var (original, _) = PlacementSetup.Create();
        var state = Enable(original);
        var first = Request(state);
        for (var i = 0; i < PlacementEvaluation.Limit; i++)
        {
            var edit = i == 0 ? first : Request(state);
            _ = edit.Prepare(state, out var command);
            state = command!.Evaluation!.Apply(state, state.Revision + 1, 2);
            var claim = state.Ranges!.Metadata.PendingEvaluation!;
            var decision = claim with { Result = EvaluationResult.NoAction };
            state = decision.Apply(state, state.Revision + 1, 2);
        }

        var restored = PlacementSetup.Restore(state);
        _ = await Assert.That(Request(restored).Prepare(restored, out _)!.Code).IsEqualTo(CommandCode.ChangeRefused);
        var retry = first.Prepare(restored, out _)!;
        _ = await Assert.That(retry.Operation!.Stage).IsEqualTo("NoAction");
        _ = await Assert.That(retry.Operation.PlacementOperationRef).IsNull();
        _ = await Assert.That(retry.Operation.AcceptedRevision).IsEqualTo(original.Revision + 1);
    }

    private static CatalogCheckpoint Enable(CatalogCheckpoint state) =>
        state with { Ranges = state.Ranges! with { Metadata = state.Ranges.Metadata with { Evaluations = [] } } };

    private static RebalanceCommand Request(CatalogCheckpoint state, Guid? id = null) => new(new RebalanceRequest
    {
        ClusterId = state.ClusterId,
        ExpectedCatalogRevision = state.Revision,
        ExpectedPolicyRevision = state.Ranges!.Metadata.Policy.Revision,
        OperationId = id ?? Guid.NewGuid(),
    });

    private static PlacementEvaluation Proposal(PlacementEvaluation claim) => claim with
    {
        Result = EvaluationResult.Proposed,
        Plan = Move with { Id = Guid.NewGuid(), EvaluationId = claim.OperationId },
    };

    private static CatalogCheckpoint Replay(CatalogCheckpoint state, CatalogGenesisFile genesis, PlacementEvaluation evaluation, ulong term)
    {
        var command = RebalanceCommand.Entry(state, evaluation) with { Index = state.Revision + 1, Term = term };
        var entry = new FollowerLogEntry(command.Index, command.Term, CatalogLogCodec.Encode(command));
        return PlacementSetup.Restore(CatalogLogApply.Apply(state, genesis, in entry, true));
    }
}
