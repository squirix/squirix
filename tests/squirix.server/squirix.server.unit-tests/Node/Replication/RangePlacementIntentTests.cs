using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Replays placement log records and checkpoint replacement without granting authority.</summary>
public sealed partial class RangePlacementIntentTests
{
    private static readonly Guid Group = Guid.NewGuid();
    private static readonly Guid Range = Guid.NewGuid();
    private static readonly RangeLeadershipOutcome Winner = new(RangeLeadershipResult.Elected, "bravo", 3, 1);
    private static readonly RangePlacementIntent Move = new(
        Guid.NewGuid(), 1, 4, RangePlacementKind.Leader, Group, Range, "bravo", 0, Guid.Empty, "alpha", 9200, 9500, 7500, 10, 0, 30, LeaderTerm: 2);

    /// <summary>A new coordinator sees pending work first and restarts the entire uncertain cooldown.</summary>
    [Test]
    public async Task ReplaysPendingThenRestartsCooldown()
    {
        var (state, genesis) = Create();
        var accepted = Replay(state, genesis, new(state.Revision, Move));
        var restored = Restore(accepted);
        var clock = new FakeTimeProvider();
        var started = clock.GetTimestamp();
        clock.Advance(TimeSpan.FromMinutes(5));
        var queue = restored.Ranges!.Metadata.Placement;
        _ = await Assert.That(queue.Pending).IsEqualTo(Move);
        _ = await Assert.That(queue.AcceptedAt).IsEqualTo(5UL);
        _ = await Assert.That(queue.Blocked(clock, started)).IsTrue();
        _ = await Assert.That(restored.Ranges.Routes[0]).IsEqualTo(state.Ranges!.Routes[0]);

        var next = Move with { Id = Guid.NewGuid() };
        var conflict = Replay(restored, genesis, new(restored.Revision, next));
        var mismatch = Replay(conflict, genesis, new(conflict.Revision, Move with { Settled = 7000 }, Complete: true, Leadership: Winner));
        _ = await Assert.That(mismatch.Ranges!.Metadata.Placement).IsEqualTo(queue);
        var completed = Restore(Replay(mismatch, genesis, new(mismatch.Revision, Move, Complete: true, Leadership: Winner)));
        accepted.ValidateSuccessor(completed);
        queue = completed.Ranges!.Metadata.Placement;
        _ = await Assert.That(queue.Pending).IsNull();
        _ = await Assert.That(queue.Completed).IsEqualTo(Move);
        _ = await Assert.That(queue.Leadership).IsEqualTo(Winner);
        _ = await Assert.That(queue.CompletedAt).IsEqualTo(completed.Revision);
        var recovered = clock.GetTimestamp();
        clock.Advance(TimeSpan.FromSeconds(29));
        _ = await Assert.That(queue.Blocked(clock, recovered)).IsTrue();
        clock.Advance(TimeSpan.FromSeconds(1));
        _ = await Assert.That(queue.Blocked(clock, recovered)).IsFalse();

        var stale = Replay(completed, genesis, new(completed.Revision, next));
        var duplicate = Replay(stale, genesis, new(stale.Revision, Move, AfterCooldown: queue.CompletedAt));
        _ = await Assert.That(duplicate.Ranges!.Metadata.Placement).IsEqualTo(queue);
        var replacement = Restore(Replay(duplicate, genesis, new(duplicate.Revision, next, AfterCooldown: queue.CompletedAt)));
        _ = await Assert.That(replacement.Ranges!.Metadata.Placement.Pending).IsEqualTo(next);
        completed.ValidateSuccessor(replacement);
        var lost = state with { Revision = replacement.Revision + 1 };
        _ = await Assert.That(() => completed.ValidateSuccessor(lost)).Throws<InvalidDataException>();
        _ = await Assert.That(() => accepted.ValidateSuccessor(lost)).Throws<InvalidDataException>();
    }

    /// <summary>Only the enabled action at the exact map, policy and catalog revisions enters the queue.</summary>
    [Test]
    public async Task RejectsStaleDisabledAndPausedPlans()
    {
        var (state, genesis) = Create();
        var policy = state.Ranges!.Metadata.Policy;
        foreach (var blocked in new[] { policy with { Execution = default }, policy with { ObserveOnly = true }, policy with { Paused = true } })
        {
            var before = WithPolicy(state, blocked);
            var after = Replay(before, genesis, new(before.Revision, Move));
            _ = await Assert.That(after.Ranges!.Metadata.Placement.Pending).IsNull();
        }

        var stale = Replay(state, genesis, new(3, Move));
        var policyChanged = Replay(stale, genesis, new(stale.Revision, Move with { PolicyRevision = 2 }));
        var mapChanged = Replay(policyChanged, genesis, new(policyChanged.Revision, Move with { MapRevision = 3 }));
        var foreign = Replay(mapChanged, genesis, new(mapChanged.Revision, Move with { Target = "unknown" }));
        _ = await Assert.That(foreign.Ranges!.Metadata.Placement.Pending).IsNull();
        var accepted = Replay(state, genesis, new(state.Revision, Move));
        var paused = WithPolicy(accepted with { Revision = 6 }, policy with { Revision = 6, Paused = true, Execution = default });
        var closed = Restore(Replay(paused, genesis, new(paused.Revision, Move, Complete: true, Leadership: Winner)));
        _ = await Assert.That(closed.Ranges!.Metadata.Placement.Completed).IsEqualTo(Move);
    }

    /// <summary>Missing placement limits cannot admit work or obstruct completion of durable work.</summary>
    [Test]
    public async Task MissingBudgetBlocksOnlyNewIntent()
    {
        var (state, genesis) = Create();
        var missing = WithBudget(state, null);
        var refused = Replay(missing, genesis, new(missing.Revision, Move));
        _ = await Assert.That(refused.Ranges!.Metadata.Placement.Pending).IsNull();
        var accepted = Replay(state, genesis, new(state.Revision, Move));
        var completed = Replay(WithBudget(accepted, null), genesis, new(accepted.Revision, Move, Complete: true, Leadership: Winner));
        _ = await Assert.That(completed.Ranges!.Metadata.Placement.Completed).IsEqualTo(Move);
    }

    /// <summary>A valid learner identity alone cannot override the committed failure-domain requirement.</summary>
    [Test]
    public async Task LearnerMustPreserveFaultDomainsBeforeQueuing()
    {
        var (state, genesis) = Create();
        var delta = Node("delta");
        var members = new CatalogMembership(state.ClusterId, 5,
            state.Membership!.Admissions.Add(new CatalogAdmission(delta, Guid.NewGuid(), 5)), rangeFormat: true);
        var policy = state.Ranges!.Metadata.Policy;
        var budget = state.Ranges.Metadata.Budget!;
        state = WithPolicy(state with { Revision = 6, Membership = members }, policy with { Execution = new(false, true, false, false, false) });
        var intent = Move with { Kind = RangePlacementKind.Replica, Target = delta.NodeId };
        var learner = new CatalogLearnerPlan(intent.Id, Group, delta.NodeId, intent.SourceNode);
        _ = await Assert.That(state.Groups!.FindPlacement(Group)!.CanAssign(learner, members)).IsTrue();
        var host = Host(delta) with { EnrolledAt = 6, Foreground = new(100, 0, 100, 10) };
        var conflict = budget with { Hosts = budget.Hosts.Add(host with { Domain = "bravo" }) };
        var blocked = WithBudget(state, conflict);
        _ = await Assert.That(conflict.FitsExisting(blocked)).IsTrue();
        _ = await Assert.That(Replay(blocked, genesis, new(blocked.Revision, intent)).Ranges!.Metadata.Placement.Pending).IsNull();
        var allowed = WithBudget(state, budget with { Hosts = budget.Hosts.Add(host) });
        _ = await Assert.That(Replay(allowed, genesis, new(allowed.Revision, intent)).Ranges!.Metadata.Placement.Pending).IsEqualTo(intent);
    }

    /// <summary>Source export, recipient staging and the coordinator spool overlap on the shared voters.</summary>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TransferRequiresPeakHeadroomBeforeQueuing(bool split)
    {
        var (state, genesis) = Create();
        var target = Guid.NewGuid();
        var plan = new CatalogGroupPlan(Guid.NewGuid(), target, "bravo", ["alpha", "bravo", "charlie"]);
        var ready = new CatalogGroupPlacement(plan, 5, new CatalogGroupProof(target, plan.OperationId, 2, 2, 1), 6);
        var groups = new CatalogGroupDirectory(state.Groups!.Placements.Add(ready), state.Membership!, 6);
        var policy = state.Ranges!.Metadata.Policy;
        var budget = state.Ranges.Metadata.Budget!;
        state = WithPolicy(state with { Revision = 6, Groups = groups }, policy with { Execution = new(false, false, true, true, false) });
        var intent = Move with
        {
            Kind = split ? RangePlacementKind.SplitAndMove : RangePlacementKind.Transfer,
            Target = target.ToString("N"),
            Boundary = split ? 1UL << 63 : 0,
        };
        var host = budget.Hosts[0];
        var tight = budget with { Hosts = budget.Hosts.SetItem(0, host with { PerReplica = host.PerReplica with { Memory = 16 } }) };
        var blocked = WithBudget(state, tight);
        _ = await Assert.That(tight.FitsExisting(blocked)).IsTrue();
        _ = await Assert.That(Replay(blocked, genesis, new(blocked.Revision, intent)).Ranges!.Metadata.Placement.Pending).IsNull();
        _ = await Assert.That(Replay(state, genesis, new(state.Revision, intent)).Ranges!.Metadata.Placement.Pending).IsEqualTo(intent);
    }

    /// <summary>Composite plans need permission for every step and defaults permit none.</summary>
    [Test]
    public async Task GatesActionsIndependently()
    {
        foreach (var kind in Enum.GetValues<RangePlacementKind>())
            _ = await Assert.That(default(RangePlacementExecution).Allows(kind)).IsFalse();
        var transfer = new RangePlacementExecution(false, false, true, false, false);
        _ = await Assert.That(transfer.Allows(RangePlacementKind.Transfer)).IsTrue();
        _ = await Assert.That(transfer.Allows(RangePlacementKind.SplitAndMove)).IsFalse();
        _ = await Assert.That(transfer.Allows(RangePlacementKind.Colocate)).IsFalse();
        _ = await Assert.That((transfer with { Split = true }).Allows(RangePlacementKind.SplitAndMove)).IsTrue();
        _ = await Assert.That((transfer with { Merge = true }).Allows(RangePlacementKind.Colocate)).IsTrue();
        _ = await Assert.That((transfer with { Replica = true }).Allows(RangePlacementKind.Leader)).IsFalse();
    }

    private static CatalogCheckpoint Restore(CatalogCheckpoint state) => CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(state));

    private static CatalogCheckpoint WithPolicy(CatalogCheckpoint state, RangeCatalogPolicy policy) =>
        state with { Ranges = state.Ranges! with { Metadata = state.Ranges.Metadata with { Policy = policy } } };

    private static CatalogCheckpoint WithBudget(CatalogCheckpoint state, RangePlacementBudget? budget) =>
        state with { Ranges = state.Ranges! with { Metadata = state.Ranges.Metadata with { Budget = budget } } };

    private static CatalogCheckpoint Replay(CatalogCheckpoint state, CatalogGenesisFile genesis, RangePlacementIntentCommand command)
    {
        var log = new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, state.Revision + 1, 2,
            CatalogOperation.PlacementIntent, null, null, null, Intent: command);
        var entry = new FollowerLogEntry(log.Index, log.Term, CatalogLogCodec.Encode(log));
        return CatalogLogApply.Apply(state, genesis, in entry, rangeFormat: true);
    }

    private static (CatalogCheckpoint State, CatalogGenesisFile Genesis) Create()
    {
        var alpha = Node("alpha");
        var bravo = Node("bravo");
        var charlie = Node("charlie");
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Guid.NewGuid(), [alpha, bravo, charlie]);
        var budget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host(alpha), Host(bravo), Host(charlie)]);
        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, rangeFormat: true);
        var plan = new CatalogGroupPlan(Guid.NewGuid(), Group, "alpha", ["alpha", "bravo", "charlie"]);
        var group = new CatalogGroupPlacement(plan, 2, new CatalogGroupProof(Group, plan.OperationId, 2, 2, 1), 3);
        var policy = new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1) { Execution = new(true, false, false, false, false) };
        var state = new CatalogCheckpoint(manifest.ClusterId, 4, null, membership)
        {
            Groups = new CatalogGroupDirectory([group], membership, 4),
            Ranges = new RangeCatalogState(4, [new RangeRoute(Range, 0, RangeBoundaryCodec.EndOfSpace, Group, 1)],
                new RangeCatalogMetadata(policy, [], [], []) { Budget = budget }),
        };
        return (state, new CatalogGenesisFile("alpha", alpha.Incarnation, manifest, new string('a', 64)));
    }

    private static RangePlacementBudgetHost Host(CatalogNodeIdentity node) =>
        new(node.NodeId, node.Incarnation, node.NodeId, node.NodeId, true, 64, 32,
            new(100, 100, 100, 100, 100), default, new(1, 1, 1, 1, 1));

    private static CatalogNodeIdentity Node(string name) =>
        new(name, Guid.NewGuid(), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
}
