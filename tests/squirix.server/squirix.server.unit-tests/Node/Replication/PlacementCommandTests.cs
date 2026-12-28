using System;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Replication.RangePlacementIntentTests;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Checks command ownership across competing edits and checkpoint replay.</summary>
public sealed class PlacementCommandTests
{
    /// <summary>Only definite refusals can report a lost leader. An uncertain append must be reconciled.</summary>
    [Test]
    public async Task SeparatesUnknownAppendFromLeaderLoss()
    {
        var unknown = ServerOpContract.CommitOutcomeUnknown();
        _ = await Assert.That(ClusterCommandSubmission.Failure(unknown, true)).IsEqualTo(CommandCode.Unknown);
        _ = await Assert.That(ClusterCommandSubmission.Failure(StaleTermFailure.Create(null, 0), false)).IsEqualTo(CommandCode.NotCatalogLeader);
        _ = await Assert.That(ClusterCommandSubmission.Failure(StaleOwnerFailure.Create("n2", "n1"), true)).IsEqualTo(CommandCode.NotCatalogLeader);
        var unavailable = ServerOpContract.ReadQuorumUnconfirmed();
        _ = await Assert.That(ClusterCommandSubmission.Failure(unavailable, false)).IsEqualTo(CommandCode.QuorumUnavailable);
        _ = await Assert.That(ClusterCommandSubmission.Failure(unavailable, true)).IsEqualTo(CommandCode.Unknown);
        _ = await Assert.That(ClusterCommandSubmission.Failure(new OperationCanceledException(), true)).IsNull();
    }

    /// <summary>Equality after a competing edit cannot identify a writer, even if both preflights passed.</summary>
    [Test]
    public async Task PolicyAttributionUsesTheStampedRevision()
    {
        var (state, _) = PlacementSetup.Create();
        var original = state.Ranges!.Metadata.Policy;
        var edit = new PlacementEdit(state.ClusterId, state.Revision, PolicyRevision: original.Revision, Paused: !original.Paused);
        var stale = edit with { PolicyRevision = original.Revision + 1 };
        _ = await Assert.That(stale.Prepare(state, out _)).IsEqualTo(CommandCode.PolicyRevisionChanged);
        _ = await Assert.That(edit.Prepare(state, out var update)).IsEqualTo(CommandCode.Applied);
        _ = await Assert.That(update!.Policy).IsEqualTo(original with { Paused = !original.Paused });
        var index = state.Revision + 3;
        var applied = RangeDecisionLedger.Apply(state, update, index, 2);
        var later = applied with { Revision = index + 1 };
        var winner = RangePlacementWorker.EvaluatePlacement(later, update, index).Result;
        _ = await Assert.That(winner.ChangeRevision).IsEqualTo(index);
        _ = await Assert.That(winner.CatalogRevision).IsEqualTo(later.Revision);
        var loser = RangePlacementWorker.EvaluatePlacement(later, update, later.Revision).Result;
        _ = await Assert.That(loser.IsSuccess).IsFalse();
        _ = await Assert.That(loser.ChangeRevision).IsNull();
        var overwritten = RangePlacementWorker.EvaluatePlacement(later, update, index - 1).Result;
        _ = await Assert.That(overwritten.Outcome).IsEqualTo(CommandOutcome.Unknown);
    }

    /// <summary>Only the stamped enrollment can claim the matching budget after replay.</summary>
    [Test]
    public async Task EnrollmentAttributesOnlyTheWinningIndex()
    {
        var (state, _) = PlacementSetup.Create();
        var join = CatalogJoinRequest.ForRange(state.ClusterId, Guid.NewGuid(), PlacementSetup.Node("delta"), 3);
        var admitted = state with { Membership = state.Membership!.ApplyAdmission(join, "delta", 5).Membership, Revision = 5 };
        var edit = PlacementEdit.From(Request(admitted, join));
        _ = await Assert.That(edit.Prepare(admitted, out var update)).IsEqualTo(CommandCode.Applied);
        _ = await Assert.That(update).IsEqualTo(EnrollmentSetup.Enrollment(admitted).Update(admitted));
        var stale = edit with { AdmissionId = Guid.NewGuid() };
        _ = await Assert.That(stale.Prepare(admitted, out _)).IsEqualTo(CommandCode.InvalidAdmission);
        var invalid = edit with { Host = edit.Host! with { ReplicaLimit = 0 } };
        _ = await Assert.That(invalid.Prepare(admitted, out _)).IsEqualTo(CommandCode.InvalidBudget);

        var applied = PlacementSetup.Restore(RangeDecisionLedger.Apply(admitted, update!, 6, 2));
        var winner = RangePlacementWorker.EvaluatePlacement(applied, update!, 6).Result;
        _ = await Assert.That(winner.ChangeRevision).IsEqualTo(6UL);
        var loser = RangePlacementWorker.EvaluatePlacement(applied with { Revision = 7 }, update!, 7).Result;
        _ = await Assert.That(loser.Outcome).IsEqualTo(CommandOutcome.Rejected);
        _ = await Assert.That(loser.ChangeRevision).IsNull();
        var retry = invalid with { Revision = applied.Revision };
        _ = await Assert.That(retry.Prepare(applied, out _)).IsEqualTo(CommandCode.AlreadyEnrolled);
        var host = new PlacementHostBudget(applied.Ranges!.Metadata.Budget!.Hosts[^1]);
        _ = await Assert.That(host.EnrollmentRevision).IsEqualTo(winner.ChangeRevision);
        _ = await Assert.That(host.MaxReplicas).IsEqualTo(3);
    }

    private static EnrollPlacementHostRequest Request(CatalogCheckpoint state, CatalogJoinRequest join) => new()
    {
        ClusterId = state.ClusterId,
        ExpectedCatalogRevision = state.Revision,
        NodeId = join.Node.NodeId,
        Incarnation = join.Node.Incarnation,
        AdmissionId = join.OperationId,
        HostId = "delta",
        FailureDomain = "west",
        MaxReplicas = 3,
        MaxPreferredLeaders = 1,
        Capacity = new ResourceBudget(100, 100, 100, 100, 100),
        ReservedResources = new ResourceBudget(2, 1, 0, 0, 0),
        ReplicaDemand = new ResourceBudget(1, 1, 1, 1, 1),
        ForegroundBudget = new ForegroundBudget
        {
            DiskWriteBytesPerSecond = 100,
            ReservedDiskWriteBytesPerSecond = 10,
            BaselineP99LatencyTicks = 100,
            BaselineRequestsPerSecond = 10,
        },
    };
}
