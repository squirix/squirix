using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Replays placement log records and checkpoint replacement without granting authority.</summary>
public sealed partial class RangePlacementIntentTests
{
    internal static readonly Guid Group = Guid.NewGuid();
    private static readonly Guid Range = Guid.NewGuid();

    internal static readonly RangePlacementIntent Move = new(
        Guid.NewGuid(),
        1,
        4,
        RangePlacementKind.Leader,
        Group,
        Range,
        "bravo",
        0,
        Guid.Empty,
        "alpha",
        9200,
        9500,
        7500,
        10,
        0,
        30,
        2);

    internal static readonly RangeLeadershipOutcome Winner = new(RangeLeadershipResult.Elected, "bravo", 3, 1);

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

    /// <summary>A valid learner identity alone cannot override the committed failure-domain requirement.</summary>
    [Test]
    public async Task LearnerQueuePreservesFaultDomains()
    {
        var (state, genesis) = PlacementSetup.Create();
        var delta = PlacementSetup.Node("delta");
        var members = new CatalogMembership(state.ClusterId, 5, state.Membership!.Admissions.Add(new CatalogAdmission(delta, Guid.NewGuid(), 5)), true);
        var policy = state.Ranges!.Metadata.Policy;
        var budget = state.Ranges.Metadata.Budget!;
        state = PlacementSetup.WithPolicy(
            state with { Revision = 6, Membership = members },
            policy with { Execution = new RangePlacementExecution(false, true, false, false, false) });
        var intent = Move with { Kind = RangePlacementKind.Replica, Target = delta.NodeId };
        var learner = new CatalogLearnerPlan(intent.Id, Group, delta.NodeId, intent.SourceNode);
        _ = await Assert.That(state.Groups!.FindPlacement(Group)!.CanAssign(learner, members)).IsTrue();
        var host = PlacementSetup.Host(delta) with { EnrolledAt = 6, Foreground = new RangeForegroundBudget(100, 0, 100, 10) };
        var conflict = budget with { Hosts = budget.Hosts.Add(host with { Domain = "bravo" }) };
        var blocked = PlacementSetup.WithBudget(state, conflict);
        _ = await Assert.That(conflict.FitsExisting(blocked)).IsTrue();
        _ = await Assert.That(PlacementSetup.Replay(blocked, genesis, new RangePlacementIntentCommand(blocked.Revision, intent)).Ranges!.Metadata.Placement.Pending).IsNull();
        var allowed = PlacementSetup.WithBudget(state, budget with { Hosts = budget.Hosts.Add(host) });
        _ = await Assert.That(PlacementSetup.Replay(allowed, genesis, new RangePlacementIntentCommand(allowed.Revision, intent)).Ranges!.Metadata.Placement.Pending)
                        .IsEqualTo(intent);
    }

    /// <summary>A closed election without the requested winner cannot establish successful transfer.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task HistoryDistinguishesElectionFromTimeout(CancellationToken token)
    {
        var (state, genesis) = PlacementSetup.Create();
        var accepted = PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, Move));
        var query = new PageQuery { OperationKind = OperationKind.Placement };
        var pending = ClusterOperationReader.Read(accepted, query, token).Operations![0];
        var lookup = new PageQuery { OperationKey = OperationKey.Decode(pending.OperationRef) };
        var timeout = new RangeLeadershipOutcome(RangeLeadershipResult.TimedOut, "alpha", 2, 1);
        var command = new RangePlacementIntentCommand(accepted.Revision, Move, true, Leadership: timeout);
        var closed = PlacementSetup.Restore(PlacementSetup.Replay(accepted, genesis, command));
        var outcome = ClusterOperationReader.Read(closed, lookup, token).Operation!;
        _ = await Assert.That(outcome.Status).IsEqualTo(OperationState.Unknown);
        _ = await Assert.That(outcome.Stage).IsEqualTo("TimedOut");
        var elected = PlacementSetup.Replay(accepted, genesis, command with { Leadership = Winner });
        var success = ClusterOperationReader.Read(elected, lookup, token).Operation!;
        _ = await Assert.That(success.Status).IsEqualTo(OperationState.Completed);
        _ = await Assert.That(success.WinnerNodeId).IsEqualTo(Winner.Winner);
    }

    /// <summary>Missing placement limits cannot admit work or obstruct completion of durable work.</summary>
    [Test]
    public async Task MissingBudgetBlocksOnlyNewIntent()
    {
        var (state, genesis) = PlacementSetup.Create();
        var missing = PlacementSetup.WithBudget(state, null);
        var refused = PlacementSetup.Replay(missing, genesis, new RangePlacementIntentCommand(missing.Revision, Move));
        _ = await Assert.That(refused.Ranges!.Metadata.Placement.Pending).IsNull();
        var accepted = PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, Move));
        var completed = PlacementSetup.Replay(
            PlacementSetup.WithBudget(accepted, null),
            genesis,
            new RangePlacementIntentCommand(accepted.Revision, Move, true, Leadership: Winner));
        _ = await Assert.That(completed.Ranges!.Metadata.Placement.Completed).IsEqualTo(Move);
    }

    /// <summary>Only the enabled action at the exact map, policy and catalog revisions enters the queue.</summary>
    [Test]
    public async Task RejectsStaleDisabledAndPausedPlans()
    {
        var (state, genesis) = PlacementSetup.Create();
        var policy = state.Ranges!.Metadata.Policy;
        foreach (var blocked in new[] { policy with { Execution = default }, policy with { ObserveOnly = true }, policy with { Paused = true } })
        {
            var before = PlacementSetup.WithPolicy(state, in blocked);
            var after = PlacementSetup.Replay(before, genesis, new RangePlacementIntentCommand(before.Revision, Move));
            _ = await Assert.That(after.Ranges!.Metadata.Placement.Pending).IsNull();
        }

        var stale = PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(3, Move));
        var policyChanged = PlacementSetup.Replay(stale, genesis, new RangePlacementIntentCommand(stale.Revision, Move with { PolicyRevision = 2 }));
        var mapChanged = PlacementSetup.Replay(policyChanged, genesis, new RangePlacementIntentCommand(policyChanged.Revision, Move with { MapRevision = 3 }));
        var foreign = PlacementSetup.Replay(mapChanged, genesis, new RangePlacementIntentCommand(mapChanged.Revision, Move with { Target = "unknown" }));
        _ = await Assert.That(foreign.Ranges!.Metadata.Placement.Pending).IsNull();
        var accepted = PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, Move));
        var paused = PlacementSetup.WithPolicy(accepted with { Revision = 6 }, policy with { Revision = 6, Paused = true, Execution = default });
        var closed = PlacementSetup.Restore(PlacementSetup.Replay(paused, genesis, new RangePlacementIntentCommand(paused.Revision, Move, true, Leadership: Winner)));
        _ = await Assert.That(closed.Ranges!.Metadata.Placement.Completed).IsEqualTo(Move);
    }

    /// <summary>A new coordinator sees pending work first and restarts the entire uncertain cooldown.</summary>
    [Test]
    public async Task ReplaysPendingThenRestartsCooldown()
    {
        var (state, genesis) = PlacementSetup.Create();
        var accepted = PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, Move));
        var restored = PlacementSetup.Restore(accepted);
        var clock = new FakeTimeProvider();
        var started = clock.GetTimestamp();
        clock.Advance(TimeSpan.FromMinutes(5));
        var queue = restored.Ranges!.Metadata.Placement;
        _ = await Assert.That(queue.Pending).IsEqualTo(Move);
        _ = await Assert.That(queue.AcceptedAt).IsEqualTo(5UL);
        _ = await Assert.That(queue.Blocked(clock, started)).IsTrue();
        _ = await Assert.That(restored.Ranges.Routes[0]).IsEqualTo(state.Ranges!.Routes[0]);

        var next = Move with { Id = Guid.NewGuid() };
        var conflict = PlacementSetup.Replay(restored, genesis, new RangePlacementIntentCommand(restored.Revision, next));
        var mismatch = PlacementSetup.Replay(conflict, genesis, new RangePlacementIntentCommand(conflict.Revision, Move with { Settled = 7000 }, true, Leadership: Winner));
        _ = await Assert.That(mismatch.Ranges!.Metadata.Placement).IsEqualTo(queue);
        var completed = PlacementSetup.Restore(PlacementSetup.Replay(mismatch, genesis, new RangePlacementIntentCommand(mismatch.Revision, Move, true, Leadership: Winner)));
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

        var stale = PlacementSetup.Replay(completed, genesis, new RangePlacementIntentCommand(completed.Revision, next));
        var duplicate = PlacementSetup.Replay(stale, genesis, new RangePlacementIntentCommand(stale.Revision, Move, AfterCooldown: queue.CompletedAt));
        _ = await Assert.That(duplicate.Ranges!.Metadata.Placement).IsEqualTo(queue);
        var replacement = PlacementSetup.Restore(
            PlacementSetup.Replay(duplicate, genesis, new RangePlacementIntentCommand(duplicate.Revision, next, AfterCooldown: queue.CompletedAt)));
        _ = await Assert.That(replacement.Ranges!.Metadata.Placement.Pending).IsEqualTo(next);
        completed.ValidateSuccessor(replacement);
        var lost = state with { Revision = replacement.Revision + 1 };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((completed, lost), static item => item.completed.ValidateSuccessor(item.lost));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((accepted, lost), static item => item.accepted.ValidateSuccessor(item.lost));
    }

    /// <summary>Source export, recipient staging and the coordinator spool overlap on the shared voters.</summary>
    /// <param name="split">Whether to split the source range.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task TransferQueueRequiresPeakHeadroom(bool split)
    {
        var (state, genesis) = PlacementSetup.Create();
        var target = Guid.NewGuid();
        var plan = new CatalogGroupPlan(Guid.NewGuid(), target, "bravo", ["alpha", "bravo", "charlie"]);
        var ready = new CatalogGroupPlacement(plan, 5, new CatalogGroupProof(target, plan.OperationId, 2, 2, 1), 6);
        var groups = new CatalogGroupDirectory(state.Groups!.Placements.Add(ready), state.Membership!, 6);
        var policy = state.Ranges!.Metadata.Policy;
        var budget = state.Ranges.Metadata.Budget!;
        state = PlacementSetup.WithPolicy(state with { Revision = 6, Groups = groups }, policy with { Execution = new RangePlacementExecution(false, false, true, true, false) });
        var intent = Move with
        {
            Kind = split ? RangePlacementKind.SplitAndMove : RangePlacementKind.Transfer,
            Target = target.ToString("N"),
            Boundary = split ? 1UL << 63 : 0,
        };
        var host = budget.Hosts[0];
        var tight = budget with { Hosts = budget.Hosts.SetItem(0, host with { PerReplica = host.PerReplica with { Memory = 16 } }) };
        var blocked = PlacementSetup.WithBudget(state, tight);
        _ = await Assert.That(tight.FitsExisting(blocked)).IsTrue();
        _ = await Assert.That(PlacementSetup.Replay(blocked, genesis, new RangePlacementIntentCommand(blocked.Revision, intent)).Ranges!.Metadata.Placement.Pending).IsNull();
        _ = await Assert.That(PlacementSetup.Replay(state, genesis, new RangePlacementIntentCommand(state.Revision, intent)).Ranges!.Metadata.Placement.Pending).IsEqualTo(intent);
    }

    internal static class PlacementSetup
    {
        internal static (CatalogCheckpoint State, CatalogGenesisFile Genesis) Create()
        {
            var alpha = Node("alpha");
            var bravo = Node("bravo");
            var charlie = Node("charlie");
            var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Guid.NewGuid(), [alpha, bravo, charlie]);
            var budget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host(alpha), Host(bravo), Host(charlie)]);
            var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
            var plan = new CatalogGroupPlan(Guid.NewGuid(), Group, "alpha", ["alpha", "bravo", "charlie"]);
            var group = new CatalogGroupPlacement(plan, 2, new CatalogGroupProof(Group, plan.OperationId, 2, 2, 1), 3);
            var policy = new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1) { Execution = new RangePlacementExecution(true, false, false, false, false) };
            var state = new CatalogCheckpoint(manifest.ClusterId, 4, membership)
            {
                Groups = new CatalogGroupDirectory([group], membership, 4),
                Ranges = new RangeCatalogState(
                    4,
                    [new RangeRoute(Range, 0, RangeBoundaryCodec.EndOfSpace, Group, 1)],
                    new RangeCatalogMetadata(policy, [], [], []) { Budget = budget }),
            };
            return (state, new CatalogGenesisFile("alpha", alpha.Incarnation, manifest, new string('a', 64)));
        }

        internal static RangePlacementBudgetHost Host(CatalogNodeIdentity node) => new(
            node.NodeId,
            node.Incarnation,
            node.NodeId,
            node.NodeId,
            true,
            64,
            32,
            new RangePlacementResources(100, 100, 100, 100, 100),
            default,
            new RangePlacementResources(1, 1, 1, 1, 1));

        internal static CatalogNodeIdentity Node(string name) => new(
            name,
            Guid.NewGuid(),
            new Uri($"https://{name}.example:5100"),
            new Uri($"https://{name}.example:6100"),
            new Uri($"rediss://{name}.example:7100"));

        internal static CatalogCheckpoint Replay(CatalogCheckpoint state, CatalogGenesisFile genesis, RangePlacementIntentCommand command)
        {
            var log = new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                state.ClusterId,
                state.Revision + 1,
                2,
                command.Intent.Manual == null ? CatalogOperation.PlacementIntent : CatalogOperation.TransferLeadership,
                null,
                null,
                null,
                Intent: command);
            var entry = new FollowerLogEntry(log.Index, log.Term, CatalogLogCodec.Encode(log));
            return CatalogLogApply.Apply(state, genesis, in entry, true);
        }

        internal static CatalogCheckpoint Restore(CatalogCheckpoint state) => CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(state));

        internal static CatalogCheckpoint WithBudget(CatalogCheckpoint state, RangePlacementBudget? budget) =>
            state with { Ranges = state.Ranges! with { Metadata = state.Ranges.Metadata with { Budget = budget } } };

        internal static CatalogCheckpoint WithPolicy(CatalogCheckpoint state, in RangeCatalogPolicy policy) =>
            state with { Ranges = state.Ranges! with { Metadata = state.Ranges.Metadata with { Policy = policy } } };
    }
}
