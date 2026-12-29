using System;
using System.Collections.Immutable;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises the operator plan through the replicated range reducer and the restart codec.</summary>
public sealed partial class RangeExpansionLedgerTests
{
    /// <summary>A failed export releases the source but cannot start an unlimited retry loop across elections.</summary>
    [Test]
    public async Task OversizedBatchStopsAfterOneSmallerRetry()
    {
        var state = Create(out var target);
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        state = await CompleteAsync(state, Expansion(state).Split(state)!);
        var owner = state.Ranges!.Routes[1];
        for (var attempt = 0; attempt < 2; attempt++)
        {
            var id = Expansion(state).Transfer(state)!;
            var moved = owner with { Id = Id(150 + attempt), Epoch = owner.Epoch + 1, Owner = target.GroupId };
            var change = new RangeChange(id.Plan, id.Attempt, id.SourceConfiguration, id.TargetConfiguration, [owner], [moved]);
            state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, change));
            state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Abort, state.Revision, change));
            state = Apply(
                state,
                new RangeCatalogCommand(RangeCatalogAction.Release, state.Revision, change, Decision: state.Revision, Cleanup: new HandoffLogPosition(state.Revision * 10, 4)));
            _ = await Assert.That(state.Ranges!.Routes[1]).IsEqualTo(owner);
            _ = await Assert.That(Expansion(state).ExportFailures(state.Ranges.Metadata)).IsEqualTo(attempt + 1);
        }

        _ = await Assert.That(Expansion(state).Transfer(state)).IsNull();
        _ = await Assert.That(new PlacementPolicy(state, "Unknown").ExpansionBlocked).IsTrue();
        var retry = new ExpandCommand(new ExpandRequest
        {
            ClusterId = state.ClusterId,
            ExpectedCatalogRevision = 1,
            ExpectedPolicyRevision = 1,
            TargetGroupId = target.GroupId,
        });
        var stalled = retry.Prepare(state, out var proposal);
        _ = await Assert.That(proposal).IsNull();
        _ = await Assert.That(stalled?.Code).IsEqualTo(CommandCode.Blocked);
        _ = await Assert.That(stalled?.Outcome).IsEqualTo(CommandOutcome.Accepted);
        var cluster = new Clustering.Cluster(null, default);
        var result = await cluster.WaitAsync(stalled!, default);
        _ = await Assert.That(result.Code).IsEqualTo(CommandCode.Blocked);
        _ = await Assert.That(result.Operation?.Reason).IsEqualTo("ExportFailures");
        _ = await Assert.That(GroupCommands.Expansion(state, owner.Owner)?.Code).IsEqualTo(CommandCode.OperationConflict);
        var blocked = new Snapshot(new Topology(), state, string.Empty, default).Expansion!;
        var query = new PageQuery { TargetGroupId = target.GroupId };
        var operation = ClusterOperationReader.Read(state, query, default).Operations![0];
        _ = await Assert.That(operation.Status).IsEqualTo(OperationState.Blocked);
        _ = await Assert.That(operation.OperationId).IsEqualTo(blocked.OperationId);
        _ = await Assert.That(operation.TerminalRevision).IsNull();
        _ = await Assert.That(blocked.IsBlocked).IsTrue();
        _ = await Assert.That(blocked.CompletedRevision).IsNull();
        state = Pause(Pause(state, true), false);
        var resumed = retry.Prepare(state, out _);
        _ = await Assert.That(resumed?.Code).IsEqualTo(CommandCode.Accepted);
        _ = await Assert.That(resumed?.Operation?.OperationRef).IsEqualTo(stalled!.Operation!.OperationRef);
        _ = await Assert.That(Expansion(state).Transfer(state)).IsNotNull();
    }

    /// <summary>Pause blocks admission and fresh work without cancelling an already reserved split.</summary>
    [Test]
    public async Task PauseAndStaleClaimsRespectThePlan()
    {
        var state = Create(out var target);
        state = Pause(state, true);
        Reject(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        state = Pause(state, false);
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        var pending = Expansion(state).Split(state)!;
        state = Pause(state, true);
        _ = await Assert.That(Expansion(state).Split(state)).IsNull();
        Reject(state, pending with { ExpectedRevision = state.Revision });
        state = Pause(state, false);
        Reject(state, pending);
        state = await CompleteAsync(state, Expansion(state).Split(state)!, true);
        _ = await Assert.That(Expansion(state).Transfer(state)).IsNull();
        state = Pause(state, false);
        _ = await Assert.That(Expansion(state).Transfer(state)).IsNotNull();
    }

    /// <summary>A pending reservation must belong to this expansion and cannot claim terminal cleanup.</summary>
    [Test]
    public void RefusesForgedPendingHistory()
    {
        var state = Create(out var target);
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        var reserved = Apply(state, Expansion(state).Split(state)!);
        var metadata = reserved.Ranges!.Metadata;
        History.RejectCheckpoint(reserved, History.ReplaceLastPlan(metadata));
        History.RejectCheckpoint(reserved, metadata with { Expansion = Expansion(reserved) with { Completed = reserved.Revision } });
    }

    /// <summary>A new group cannot consume the next copy budget between a split and the transfer.</summary>
    [Test]
    public async Task ReservesStagingHeadroomBetweenBatches()
    {
        var state = Create(out var target);
        var ranges = state.Ranges!;
        var budget = ranges.Metadata.Budget!;
        var hosts = budget.Hosts.ToBuilder();
        for (var i = 0; i < hosts.Count; i++)
        {
            var host = hosts[i];
            hosts[i] = host with { Capacity = host.Capacity with { Disk = 10 * host.PerReplica.Disk } };
        }

        budget = budget with { Hosts = hosts.ToImmutable() };
        state = state with { Ranges = ranges with { Metadata = ranges.Metadata with { Budget = budget } } };
        var fifth = RangeGroupAllocation.CreateOnline(state.ClusterId, Id(120), "alpha", target.Voters);
        _ = await Assert.That(budget.Allows(state, fifth)).IsTrue();
        _ = await Assert.That(hosts[0].Fits(5, copies: 3, admission: true)).IsFalse();

        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId));
        state = await CompleteAsync(state, Expansion(state).Split(state)!);
        _ = await Assert.That(budget.Allows(state, fifth)).IsFalse();
        _ = await Assert.That(budget.AllowsTransfer(state, ranges.Routes[0].Owner, target.GroupId)).IsTrue();
    }

    /// <summary>Every catalog transition survives recovery, including publication before cleanup.</summary>
    [Test]
    public async Task ResumesThroughFinalRelease()
    {
        var state = Create(out var target);
        var original = state.Ranges!.Routes;
        var begin = new RangeCatalogCommand(RangeCatalogAction.Expand, state.Revision, Group: target.GroupId);
        Reject(state, begin with { ExpectedRevision = state.Revision - 1 });
        Reject(state, begin with { Group = original[0].Owner });
        state = Apply(state, begin);
        var accepted = state.Revision;
        Reject(state, begin with { ExpectedRevision = accepted });
        _ = await Assert.That(Expansion(state)).IsEqualTo(new RangeExpansion(target.GroupId, target.OperationId, accepted));
        for (var i = 0; i < original.Length; i++)
        {
            await VerifyClearAsync(state, false);
            var split = Expansion(state).Split(state)!;
            var change = split.Change!;
            _ = await Assert.That(change.Parents[0]).IsEqualTo(original[i]);
            _ = await Assert.That(change.Plan).IsEqualTo(target.OperationId);
            _ = await Assert.That(RangeDecisionLedger.Uses(state, original[i].Owner)).IsTrue();
            Reject(state, split with { Change = change with { Plan = Id(101) } });
            state = await CompleteAsync(state, split);
            await VerifyClearAsync(state, false);

            var transfer = Expansion(state).Transfer(state)!;
            _ = await Assert.That(transfer.Parent).IsEqualTo(change.Successors[1]);
            _ = await Assert.That(transfer.Plan).IsEqualTo(target.OperationId);
            var moved = transfer.Parent with { Id = Id(80 + i), Owner = transfer.Target, Epoch = transfer.Parent.Epoch + 1 };
            var move = new RangeChange(transfer.Plan, transfer.Attempt, transfer.SourceConfiguration, transfer.TargetConfiguration, [transfer.Parent], [moved]);
            state = await CompleteAsync(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, move));
            _ = await Assert.That(state.Ranges!.Routes[i * 2]).IsEqualTo(change.Successors[0]);
            _ = await Assert.That(state.Ranges.Routes[(i * 2) + 1]).IsEqualTo(moved);
        }

        _ = await Assert.That(Expansion(state)).IsEqualTo(new RangeExpansion(target.GroupId, target.OperationId, accepted, state.Revision));
        await VerifyClearAsync(state, true);
        _ = await Assert.That(Expansion(state).Split(state)).IsNull();
        _ = await Assert.That(Expansion(state).Transfer(state)).IsNull();
        _ = await Assert.That(RangeDecisionLedger.Uses(state, target.GroupId)).IsFalse();
        _ = await Assert.That(state.Ranges!.Routes.Length).IsEqualTo(6);
        UInt128 received = 0;
        foreach (var route in state.Ranges.Routes)
        {
            if (route.Owner == target.GroupId)
                received += route.End - route.Start;
        }

        _ = await Assert.That(received).IsEqualTo(RangeBoundaryCodec.EndOfSpace / 4U);
        Reject(state, begin with { ExpectedRevision = state.Revision });
        await History.VerifyCompletedAsync(state);
    }

    private static CatalogCheckpoint Apply(CatalogCheckpoint before, RangeCatalogCommand command)
    {
        var next = RangeDecisionLedger.Apply(before, command, before.Revision + 1, 3);
        if (next.Revision != before.Revision + 1)
            throw new InvalidDataException($"Unexpected refusal of {command.Action} at {before.Revision}.");

        var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
        before.ValidateSuccessor(recovered);
        return recovered;
    }

    private static async Task<CatalogCheckpoint> CompleteAsync(CatalogCheckpoint state, RangeCatalogCommand command, bool pauseAfterReserve = false)
    {
        var change = command.Change!;
        var opened = Apply(state, command);
        var index = opened.Revision * 10;
        var barrier = new HandoffLogPosition(index, 4);
        var digest = change.IsTransfer
            ? new string('a', 64)
            : new RangeGeometryRecord(state.ClusterId, change, opened.Revision, RangeGeometryStep.Fence, barrier, barrier).FenceDigest();
        if (pauseAfterReserve)
            opened = Pause(opened, true);
        var committed = Apply(
            opened,
            new RangeCatalogCommand(RangeCatalogAction.Commit, opened.Revision, change, barrier, change.IsTransfer ? new HandoffLogPosition(index + 1, 4) : null, digest));
        _ = await Assert.That(committed.Ranges!.Routes.AsSpan().SequenceEqual(state.Ranges!.Routes.AsSpan())).IsTrue();
        var published = Apply(
            committed,
            new RangeCatalogCommand(RangeCatalogAction.Publish, committed.Revision, change, Decision: committed.Revision, Applied: new HandoffLogPosition(index + 2, 4)));
        _ = await Assert.That(Expansion(published).Completed).IsEqualTo(Expansion(state).Completed);
        _ = await Assert.That(Expansion(published).Split(published)).IsNull();
        _ = await Assert.That(Expansion(published).Transfer(published)).IsNull();
        var release = new RangeCatalogCommand(RangeCatalogAction.Release, published.Revision, change, Decision: committed.Revision, Cleanup: new HandoffLogPosition(index + 3, 4));
        Reject(published, release with { Decision = committed.Revision - 1 });
        return Apply(published, release);
    }

    private static CatalogCheckpoint Create(out CatalogGroupPlan target)
    {
        var nodes = new[] { Node("alpha", 1), Node("bravo", 2), Node("charlie", 3) };
        var budget = new RangePlacementBudget(1, 3, 8, 3, 2, [Host(nodes[0]), Host(nodes[1]), Host(nodes[2])]);
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, Id(10), [.. nodes])
        {
            PlacementBudget = budget,
            InitialGroups = 3,
        }.Canonicalize();
        var membership = CatalogMembership.Bootstrap(manifest, 1);
        var founders = RangeGroupAllocation.CreatePlans(manifest);
        target = RangeGroupAllocation.CreateOnline(manifest.ClusterId, Id(11), "alpha", founders[0].Voters);
        var placements = ImmutableArray.CreateBuilder<CatalogGroupPlacement>(4);
        ulong revision = 2;
        foreach (var plan in founders.Add(target))
        {
            var proof = new CatalogGroupProof(plan.GroupId, plan.OperationId, 2, 2, 1);
            placements.Add(new CatalogGroupPlacement(plan, revision, proof, revision + 1));
            revision += 2;
        }

        var policy = new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1)
        {
            Execution = new RangePlacementExecution(false, false, true, true, false),
        };
        var metadata = new RangeCatalogMetadata(policy, [], [], [])
        {
            NamespaceQuota = RangeNamespaceQuota.From(manifest),
            Budget = budget,
        };
        var state = new CatalogCheckpoint(manifest.ClusterId, revision, membership)
        {
            Groups = new CatalogGroupDirectory(placements.MoveToImmutable(), membership, revision),
            Ranges = new RangeCatalogState(0, [], metadata),
        };
        return Apply(
            state,
            new RangeCatalogCommand(
                RangeCatalogAction.Initial,
                revision,
                Owners: [founders[0].GroupId, founders[1].GroupId, founders[2].GroupId],
                Ids:
                [
                    RangeGroupAllocation.InitialRangeId(manifest.ClusterId, 0),
                    RangeGroupAllocation.InitialRangeId(manifest.ClusterId, 1),
                    RangeGroupAllocation.InitialRangeId(manifest.ClusterId, 2),
                ]));
    }

    private static RangeExpansion Expansion(CatalogCheckpoint state) => state.Ranges!.Metadata.Expansion!;

    private static RangePlacementBudgetHost Host(CatalogNodeIdentity node) => new(
        node.NodeId,
        node.Incarnation,
        node.NodeId,
        node.NodeId,
        true,
        64,
        32,
        new RangePlacementResources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
        default,
        new RangePlacementResources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000));

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6100"),
        new Uri($"rediss://{name}.example:7100"));

    private static CatalogCheckpoint Pause(CatalogCheckpoint state, bool paused) => Apply(
        state,
        new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: state.Ranges!.Metadata.Policy with { Paused = paused }));

    private static void Reject(CatalogCheckpoint state, RangeCatalogCommand command)
    {
        var before = CatalogCheckpointStore.Pack(state);
        var after = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 3);
        if (!before.AsSpan().SequenceEqual(CatalogCheckpointStore.Pack(after)))
            throw new InvalidDataException($"Unexpected acceptance of {command.Action} at {state.Revision}.");
    }

    private static async Task VerifyClearAsync(CatalogCheckpoint state, bool allowed)
    {
        _ = await Assert.That(NativeRangeAuthority.HasPendingChanges(state)).IsEqualTo(!allowed);
        _ = await Assert.That(NativeRangeAuthority.TryResolve(state, "default", "key", out var owner)).IsTrue();
        var direct = owner.Hint(state.ClusterId, 3);
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "default", "key", in direct)).IsTrue();
        var clear = direct with { Range = direct.Range! with { ClearRevision = state.Revision } };
        _ = await Assert.That(NativeRangeAuthority.Matches(state, "default", "key", in clear)).IsEqualTo(allowed);
    }

    private static class History
    {
        internal static void RejectCheckpoint(CatalogCheckpoint state, RangeCatalogMetadata metadata)
        {
            var forged = state with { Ranges = state.Ranges! with { Metadata = metadata } };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(forged, static item => item.Validate());
        }

        internal static RangeCatalogMetadata ReplaceLastPlan(RangeCatalogMetadata metadata)
        {
            var last = metadata.Decisions[^1];
            var forged = last with { Change = last.Change with { Plan = Id(205) } };
            return metadata with { Decisions = metadata.Decisions.SetItem(metadata.Decisions.Length - 1, forged) };
        }

        internal static async Task VerifyCompletedAsync(CatalogCheckpoint state)
        {
            var metadata = state.Ranges!.Metadata;
            var completed = Expansion(state);
            var declaration = state.Groups!.FindPlan(completed.Target)!;
            var declared = GroupCommands.Declaration(state, declaration)!.Operation!;
            var expansion = GroupCommands.Expansion(state, completed.Target)!.Operation!;
            _ = await Assert.That(declared.OperationId).IsEqualTo(expansion.OperationId);
            _ = await Assert.That(declared.OperationRef).IsNotEqualTo(expansion.OperationRef);
            var query = new PageQuery { OperationId = completed.Plan, OperationKind = OperationKind.Expansion };
            var operation = ClusterOperationReader.Read(state, query, default).Operations![0];
            _ = await Assert.That(operation.Status).IsEqualTo(OperationState.Completed);
            _ = await Assert.That(operation.TerminalRevision).IsEqualTo(completed.Completed);
            var view = new Snapshot(new Topology(), state, string.Empty, default).Expansion!;
            _ = await Assert.That(view.OperationId).IsEqualTo(completed.Plan);
            _ = await Assert.That(view.CompletedRevision).IsEqualTo(completed.Completed);
            _ = await Assert.That(view.IsBlocked).IsFalse();
            RejectCheckpoint(state, metadata with { Expansion = completed with { Completed = state.Revision - 1 } });
            RejectCheckpoint(state, metadata with { Expansion = completed with { Completed = 0 } });
            RejectCheckpoint(state, metadata with { Expansion = completed with { Accepted = metadata.Decisions[0].Reservation } });
            RejectCheckpoint(state, ReplaceLastPlan(metadata));

            // A later operation may legitimately retire a child of the completed expansion.
            var parent = state.Ranges.Routes[0];
            var cut = parent.Start + 1;
            var left = parent with { Id = Id(201), End = cut, Epoch = parent.Epoch + 1 };
            var right = parent with { Id = Id(202), Start = cut, Epoch = parent.Epoch + 1 };
            var later = new RangeChange(Id(203), Id(204), 1, 1, [parent], [left, right]);
            var after = await CompleteAsync(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, later));
            _ = await Assert.That(Expansion(after)).IsEqualTo(completed);
            _ = await Assert.That(after.Ranges!.Routes[0]).IsEqualTo(left);
            RejectCheckpoint(after, after.Ranges.Metadata with { Expansion = completed with { Completed = after.Revision } });
        }
    }
}
