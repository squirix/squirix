using System;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Replication.RangePlacementIntentTests;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Validates placement intent commands before catalog replay.</summary>
public sealed class CatalogIntentTests
{
    /// <summary>Manual transfers and planner decisions use different catalog operations.</summary>
    [Test]
    public async Task RequiresMatchingIntentOperation()
    {
        var command = new RangePlacementIntentCommand(1, Move);
        var log = new CatalogLogCommand(CatalogLogCommand.RangeVersion, Guid.NewGuid(), 2, 1, CatalogOperation.PlacementIntent, null, null, null, Intent: command);
        var transfer = log with { Operation = CatalogOperation.TransferLeadership };
        var manual = Move with { Range = Guid.Empty, Manual = new ManualLeadership(Guid.NewGuid(), Guid.NewGuid(), Guid.NewGuid(), 1) };
        var request = command with { Intent = manual };

        _ = await Assert.That(log.HasShape()).IsTrue();
        _ = await Assert.That((log with { Intent = null }).HasShape()).IsFalse();
        _ = await Assert.That((log with { Intent = request }).HasShape()).IsFalse();
        _ = await Assert.That(transfer.HasShape()).IsFalse();
        _ = await Assert.That((transfer with { Intent = request }).HasShape()).IsTrue();
        var evaluated = manual with { EvaluationId = Guid.NewGuid() };
        var completed = request with { Intent = evaluated, Complete = true, Leadership = Winner };
        _ = await Assert.That((transfer with { Intent = completed }).HasShape()).IsFalse();
    }

    /// <summary>An evaluated plan may advance or complete, but cannot be submitted a second time.</summary>
    [Test]
    public async Task EvaluatedPlanAllowsOnlyFollowUpSteps()
    {
        var plan = Move with { EvaluationId = Guid.NewGuid() };
        var command = new RangePlacementIntentCommand(1, plan);
        var log = new CatalogLogCommand(CatalogLogCommand.RangeVersion, Guid.NewGuid(), 2, 1, CatalogOperation.PlacementIntent, null, null, null, Intent: command);
        var completed = command with { Complete = true, Leadership = Winner };
        var assignment = command with { Intent = plan with { Kind = RangePlacementKind.Replica }, AssignReplica = true };

        _ = await Assert.That(log.HasShape()).IsFalse();
        _ = await Assert.That((log with { Intent = completed }).HasShape()).IsTrue();
        _ = await Assert.That((log with { Intent = assignment }).HasShape()).IsTrue();
    }
}
