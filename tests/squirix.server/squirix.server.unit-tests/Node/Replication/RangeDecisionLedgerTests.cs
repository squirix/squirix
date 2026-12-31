using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Replays the catalog across coordinator changes between each pair of decisions.</summary>
public sealed class RangeDecisionLedgerTests
{
    private static readonly Guid Source = Id(2);
    private static readonly Guid Target = Id(3);
    private static readonly RangeRoute Parent = new(Id(4), 0, RangeBoundaryCodec.EndOfSpace, Source, 1);
    private static readonly RangeRoute Left = new(Id(5), 0, 1UL << 63, Source, 2);

    private static readonly RangeRoute Right = new(Id(6), 1UL << 63, RangeBoundaryCodec.EndOfSpace, Source, 2);

    private static readonly RangeChange Split = new(Id(10), Id(11), 1, 1, [Parent], [Left, Right]);

    private static readonly RangeChange Transfer = new(Id(12), Id(13), 1, 1, [Parent], [Parent with { Id = Id(7), Owner = Target, Epoch = 2 }]);

    /// <summary>Full reads respect the combined record limit while pages project only the requested intervals.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task OversizedViewRequiresPages(CancellationToken token)
    {
        var state = Create();
        var routes = new RangeRoute[Capabilities.ProjectionLimit - 6];
        var start = 0UL;
        for (var i = 0; i < routes.Length; i++)
        {
            routes[i] = new RangeRoute(Id(i + 100), start, start + 1, Source, 1);
            start++;
        }

        routes[^1] = routes[^1] with { End = RangeBoundaryCodec.EndOfSpace };

        var full = state with { Ranges = state.Ranges! with { Routes = [.. routes] } };
        routes[^1] = routes[^1] with { End = Right.Start };
        var larger = full with { Ranges = full.Ranges with { Routes = [.. routes, Right] } };
        _ = await Assert.That(ClusterTopologyReader.ExceedsLimit(full, ClusterCollection.Topology)).IsFalse();
        _ = await Assert.That(ClusterTopologyReader.ExceedsLimit(larger, ClusterCollection.Topology)).IsTrue();
        var reserved = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Reserve, 13, Transfer));
        var aborted = Apply(reserved, new RangeCatalogCommand(RangeCatalogAction.Abort, 14, Transfer));
        var released = Apply(aborted, new RangeCatalogCommand(RangeCatalogAction.Release, 15, Transfer, Decision: 15, Cleanup: new HandoffLogPosition(102, 4)));
        var active = aborted with { Ranges = aborted.Ranges! with { Routes = full.Ranges.Routes } };
        var cleaned = released with { Ranges = released.Ranges! with { Routes = full.Ranges.Routes } };
        _ = await Assert.That(ClusterTopologyReader.ExceedsLimit(active, ClusterCollection.Snapshot)).IsTrue();
        _ = await Assert.That(ClusterTopologyReader.ExceedsLimit(cleaned, ClusterCollection.Snapshot)).IsFalse();
        var view = new ClusterReadView(ReadStatus.ProjectionTooLarge, larger) { EventCursor = "before" };
        var result = new ConfirmedSnapshotResult(view, token);
        _ = await Assert.That(result.Snapshot).IsNull();
        _ = await Assert.That(result.EventCursor).IsEqualTo("before");
        _ = await Assert.That(result.CatalogRevision).IsEqualTo(larger.Revision);
        var page = ClusterTopologyReader.ReadIntervals(larger, new PageQuery { Limit = 500 }, token);
        _ = await Assert.That(page.Ranges!.Count).IsEqualTo(500);
        _ = await Assert.That(page.Continuation).IsNotNull();
        var invalid = new PageQuery { Limit = 501 };
        _ = await Assert.That(ClusterTopologyReader.IsValidPage(invalid, ClusterCollection.Ranges, state.ClusterId)).IsFalse();
    }

    /// <summary>Abort remains exclusive until the participant acknowledges cleanup.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task AbortBlocksLateCommitAndAttemptReuse(CancellationToken token)
    {
        var reserved = Apply(Create(), new RangeCatalogCommand(RangeCatalogAction.Reserve, 13, Transfer));
        var aborted = Apply(reserved, new RangeCatalogCommand(RangeCatalogAction.Abort, 14, Transfer));
        await VerifySnapshotAsync(aborted, RangeTransitionStage.Aborted, token);
        _ = await Assert.That(aborted.Ranges!.Metadata.Decisions[0].Aborted).IsTrue();
        Reject(aborted, Commit(15, Transfer));
        Reject(aborted, new RangeCatalogCommand(RangeCatalogAction.Reserve, 15, Split));
        var released = Apply(aborted, new RangeCatalogCommand(RangeCatalogAction.Release, 15, Transfer, Decision: 15, Cleanup: new HandoffLogPosition(102, 4)));
        var history = new PageQuery { OperationKind = OperationKind.RangeChange, OperationId = Transfer.Attempt };
        var operation = ClusterOperationReader.Read(released, history, token).Operations![0];
        _ = await Assert.That(operation.Status).IsEqualTo(OperationState.Rejected);
        _ = await Assert.That(operation.Reason).IsEqualTo("Aborted");
        _ = await Assert.That(operation.TerminalRevision).IsEqualTo(16UL);
        Reject(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 16, Transfer));
        Reject(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 16, Split with { Attempt = Transfer.Attempt }));
        var fresh = Apply(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 16, Split));
        _ = await Assert.That(fresh.Ranges!.Routes[0]).IsEqualTo(Parent);
        _ = await Assert.That(fresh.Ranges.Metadata.Decisions.Length).IsEqualTo(2);
    }

    /// <summary>Checks that drain preserves capacity for unseen namespaces.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task DrainPreservesUnseenNamespaceCapacity()
    {
        var founder = RangeGroupAllocation.InitialGroupId(Id(1), 0);
        var empty = RangeGroupAllocation.InitialGroupId(Id(1), 1);
        var before = Create(founder);
        var ranges = before.Ranges!;
        var metadata = ranges.Metadata with { NamespaceQuota = new RangeNamespaceQuota(1, 3) };
        before = before with { Ranges = ranges with { Metadata = metadata } };
        before.Validate();
        Reject(before, new RangeCatalogCommand(RangeCatalogAction.Drain, before.Revision, Group: founder));
        _ = await Assert.That(RangeGroupLifecycle.Referenced(before, founder)).IsTrue();
        var other = Create(empty) with { Ranges = before.Ranges };
        var next = Apply(other, new RangeCatalogCommand(RangeCatalogAction.Drain, other.Revision, Group: empty));
        _ = await Assert.That(RangeGroupLifecycle.IsDraining(next, empty)).IsTrue();
    }

    /// <summary>A split and subsequent merge replace whole parent sets and never reuse retired identities.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task GeometryPublicationIsAtomicOnRecovery(CancellationToken token)
    {
        var opened = Apply(Create(), new RangeCatalogCommand(RangeCatalogAction.Reserve, 13, Split));
        await VerifySnapshotAsync(opened, RangeTransitionStage.AwaitingDecision, token);
        var fence = new RangeGeometryRecord(Id(1), Split, 14, RangeGeometryStep.Fence, new HandoffLogPosition(100, 4), new HandoffLogPosition(100, 4));
        Reject(opened, Commit(14, Split));
        Reject(opened, Commit(14, Split) with { Digest = (fence with { Reservation = 13 }).FenceDigest() });
        var fenced = Apply(opened, Commit(14, Split) with { Digest = fence.FenceDigest() });
        await VerifySnapshotAsync(fenced, RangeTransitionStage.Committed, token);
        _ = await Assert.That(fenced.Ranges!.Routes.Length).IsEqualTo(1);
        var split = Apply(fenced, new RangeCatalogCommand(RangeCatalogAction.Publish, 15, Split, Decision: 15, Applied: new HandoffLogPosition(102, 4)));
        await VerifySnapshotAsync(split, RangeTransitionStage.Published, token);
        await ClusterEventLogTests.VerifyPublicationAsync(fenced, split, EventKind.RangeSplit);
        _ = await Assert.That(split.Ranges!.Routes.AsSpan().SequenceEqual(Split.Successors.AsSpan())).IsTrue();
        var released = Apply(split, new RangeCatalogCommand(RangeCatalogAction.Release, 16, Split, Decision: 15, Cleanup: new HandoffLogPosition(103, 4)));
        await VerifySnapshotAsync(released, null, token);
        var successor = Parent with { Id = Id(18), Epoch = 3 };
        var merge = new RangeChange(Id(16), Id(17), 1, 1, [Left, Right], [successor]);
        Reject(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 17, merge with { Successors = [successor with { Id = Parent.Id }] }));
        var merging = Apply(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 17, merge));
        await VerifySnapshotAsync(merging, RangeTransitionStage.AwaitingDecision, token);
        Reject(merging, Commit(18, merge));
        var mergedFence = new RangeGeometryRecord(Id(1), merge, 18, RangeGeometryStep.Fence, new HandoffLogPosition(104, 4), new HandoffLogPosition(104, 4));
        Reject(merging, Commit(18, merge) with { Barrier = mergedFence.Position, Digest = fence.FenceDigest() });
        var committed = Apply(merging, Commit(18, merge) with { Barrier = mergedFence.Position, Digest = mergedFence.FenceDigest() });
        await VerifySnapshotAsync(committed, RangeTransitionStage.Committed, token);
        _ = await Assert.That(committed.Ranges!.Routes.Length).IsEqualTo(2);
        var merged = Apply(committed, new RangeCatalogCommand(RangeCatalogAction.Publish, 19, merge, Decision: 19, Applied: new HandoffLogPosition(105, 4)));
        await VerifySnapshotAsync(merged, RangeTransitionStage.Published, token);
        await ClusterEventLogTests.VerifyPublicationAsync(committed, merged, EventKind.RangeMerged);
        await VerifyRangePageAsync(split, merged, token);
        _ = await Assert.That(merged.Ranges!.Routes.Length).IsEqualTo(1);
        _ = await Assert.That(merged.Ranges.Routes[0]).IsEqualTo(successor);
        var cleaned = Apply(merged, new RangeCatalogCommand(RangeCatalogAction.Release, 20, merge, Decision: 19, Cleanup: new HandoffLogPosition(106, 4)));
        await VerifySnapshotAsync(cleaned, null, token);
        _ = await Assert.That(merged.Ranges.Metadata.Retired.Length).IsEqualTo(3);
    }

    /// <summary>Checks that grant driver recovers from stale replies across tenures.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task GrantDriverRejectsStaleTenureReplies()
    {
        var before = Create();
        var ranges = before.Ranges!;
        before = before with { Ranges = ranges with { Metadata = ranges.Metadata with { NamespaceQuota = new RangeNamespaceQuota(3, 2) } } };
        var attempt = Id(75);
        var state = Apply(before, RangeGrantLedger.Propose(before, "orders", Source, Target, 1, attempt)!);
        var reply = new RangeGrantResult(Id(76), Source, new HandoffLogPosition(71, 4), false);
        var peers = new RangeHandoffDriver.Peers(
            static (_, _, _) => throw new InvalidOperationException(),
            static (_, _, _) => throw new InvalidOperationException(),
            (command, _) =>
            {
                state = Apply(state, command.Range!);
                return Task.FromResult(state);
            },
            static (_, _) => throw new InvalidOperationException())
        {
            GrantAsync = (_, _) => Task.FromResult(reply),
        };

        var reserved = Current();
        var request = CreateGrantRequest(state.ClusterId, attempt, reserved);
        var original = RangeGrantFrame.Parser.ParseFrom(request.ToByteArray());
        _ = await Assert.That(original.Find(state)).IsEqualTo(reserved);
        _ = await Assert.That(await AdvanceAsync(reserved)).IsFalse();
        reply = reply with { Attempt = attempt };
        var response = CreateGrantResponse(state.ClusterId, attempt, reserved, in reply);
        _ = await Assert.That(RangeGrantFrame.Parser.ParseFrom(response.ToByteArray()).Record).IsEqualTo(reply);
        _ = await Assert.That(await AdvanceAsync(reserved)).IsTrue();
        _ = await Assert.That(original.Find(state)).IsNull();
        _ = await Assert.That(await AdvanceAsync(reserved)).IsFalse();
        _ = await Assert.That(await AdvanceAsync(Current())).IsFalse();
        reply = new RangeGrantResult(attempt, Target, new HandoffLogPosition(53, 6), false);
        _ = await Assert.That(await AdvanceAsync(Current())).IsTrue();

        // The donor is the expected group again, but the original debit request must stay stale.
        _ = await Assert.That(original.Find(state)).IsNull();
        reply = new RangeGrantResult(attempt, Source, new HandoffLogPosition(71, 4), false);
        _ = await Assert.That(await AdvanceAsync(Current())).IsFalse();
        reply = reply with { Position = new HandoffLogPosition(72, 5) };
        _ = await Assert.That(await AdvanceAsync(Current())).IsTrue();
        _ = await Assert.That(await AdvanceAsync(Current())).IsFalse();
        _ = await Assert.That(state.Revision).IsEqualTo(17UL);
        before.ValidateSuccessor(state);
        return;

        Task<bool> AdvanceAsync(RangeGrantDecision proof)
        {
            return RangeGrantDriver.AdvanceAsync(state, proof, peers, CancellationToken.None);
        }

        RangeGrantDecision Current()
        {
            return RangeGrantLedger.Find(state.Ranges!.Metadata, attempt)!;
        }
    }

    /// <summary>Checks that grant reservations fence reconfiguration and duplicate credit.</summary>
    /// <param name="refused">Whether the request was refused.</param>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task GrantsFenceReconfigureAndDoubleCredit(bool refused)
    {
        var before = Create();
        var ranges = before.Ranges!;
        before = before with { Ranges = ranges with { Metadata = ranges.Metadata with { NamespaceQuota = new RangeNamespaceQuota(3, 2) } } };
        var intent = new RangeGrantIntent(Id(60), "orders", Source, Target, 1, 1, 1, 0, 0);
        var reserve = RangeGrantLedger.Propose(before, "orders", Source, Target, 1, intent.Attempt)!;
        _ = await Assert.That(reserve.Grant).IsEqualTo(intent);
        var pending = Apply(before, reserve);
        Reject(pending, reserve with { ExpectedRevision = pending.Revision });
        Reject(pending, new RangeCatalogCommand(RangeCatalogAction.Reserve, pending.Revision, Split));
        Reject(pending, reserve with { ExpectedRevision = pending.Revision, Result = new RangeGrantResult(intent.Attempt, Target, new HandoffLogPosition(80, 4), false) });
        var decided = Apply(
            pending,
            reserve with
            {
                ExpectedRevision = pending.Revision,
                Result = new RangeGrantResult(intent.Attempt, Source, new HandoffLogPosition(71, 4), refused),
            });
        var credit = reserve with { ExpectedRevision = decided.Revision, Result = new RangeGrantResult(intent.Attempt, Target, new HandoffLogPosition(80, 4), false) };
        if (refused)
            Reject(decided, credit);
        else
            decided = Apply(decided, credit);
        Reject(decided, credit with { ExpectedRevision = decided.Revision });
        _ = await Assert.That(RangeDecisionLedger.Uses(decided, Source)).IsTrue();
        var closed = Apply(
            decided,
            reserve with
            {
                ExpectedRevision = decided.Revision,
                Result = new RangeGrantResult(intent.Attempt, Source, new HandoffLogPosition(72, 5), refused),
            });
        before.ValidateSuccessor(closed);
        _ = await Assert.That(RangeDecisionLedger.Uses(closed, Source)).IsFalse();
        _ = await Assert.That(RangeDecisionLedger.Uses(closed, Target)).IsFalse();
        Reject(closed, reserve with { ExpectedRevision = closed.Revision, Grant = intent with { Attempt = Id(61) } });
        var next = intent with { Attempt = Id(62), DonorRevision = 1, RecipientRevision = refused ? 0UL : 1UL };
        var proposal = RangeGrantLedger.Propose(closed, "orders", Source, Target, 1, next.Attempt)!;
        _ = await Assert.That(proposal.Grant).IsEqualTo(next);
        _ = Apply(closed, proposal);
    }

    /// <summary>A prefix moves only once and keeps both voter sets pinned through final cleanup.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task PrefixSurvivesEveryCatalogRestart(CancellationToken token)
    {
        var cursor = HandoffBoundary.FromKey("cache", "abc"u8);
        var first = Transfer with { Through = cursor };
        var held = Apply(Create(), new RangeCatalogCommand(RangeCatalogAction.Reserve, 13, first));
        var committed = Apply(held, Commit(14, first));
        var active = Apply(committed, new RangeCatalogCommand(RangeCatalogAction.Publish, 15, first, Decision: 15, Applied: new HandoffLogPosition(82, 5)));
        _ = await Assert.That(active.Ranges!.Routes[0]).IsEqualTo(Parent);
        _ = await Assert.That(active.Ranges.Metadata.Overlays[0].Key).IsEqualTo("abc");
        var next = Transfer with { Attempt = Id(80), After = cursor, Successors = [Transfer.Successors[0] with { Id = Id(81) }] };
        Reject(active, new RangeCatalogCommand(RangeCatalogAction.Reserve, 16, next));
        var released = Apply(active, new RangeCatalogCommand(RangeCatalogAction.Release, 16, first, Decision: 15, Cleanup: new HandoffLogPosition(102, 4)));
        _ = await Assert.That(RangeDecisionLedger.Uses(released, Source)).IsTrue();
        Reject(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 17, Split));
        Reject(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 17, next with { After = null }));
        Reject(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 17, next with { Through = cursor }));
        _ = await Assert.That(Snapshot(active, token).ActiveRangeChanges[0].IsPartial).IsTrue();
        _ = await Assert.That(Snapshot(released, token).ActiveRangeChanges.IsEmpty).IsTrue();
        var page = new RangesResult(ClusterTopologyReader.ReadIntervals(released, new PageQuery(), token), false);
        _ = await Assert.That(page.HasRangeOverlays).IsTrue();
        _ = await Assert.That(page.RangeMapRevision).IsEqualTo(released.Ranges!.Revision);
        _ = await Assert.That(Snapshot(released, token).PartialTransfers[0].TargetGroupId).IsEqualTo(Target);
        _ = await Assert.That(Snapshot(released, token).Topology.Ranges[0].OwnerGroupId).IsEqualTo(Source);
        var final = Apply(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 17, next));
        Reject(final, Commit(18, next) with { Barrier = new HandoffLogPosition(101, 4), Ready = new HandoffLogPosition(83, 6) });
        Reject(final, Commit(18, next) with { Barrier = new HandoffLogPosition(103, 5), Ready = new HandoffLogPosition(81, 5) });
        var decided = Apply(final, Commit(18, next) with { Barrier = new HandoffLogPosition(103, 5), Ready = new HandoffLogPosition(83, 6) });
        var published = Apply(decided, new RangeCatalogCommand(RangeCatalogAction.Publish, 19, next, Decision: 19, Applied: new HandoffLogPosition(84, 6)));
        _ = await Assert.That(Snapshot(published, token).PartialTransfers.IsEmpty).IsTrue();
        _ = await Assert.That(published.Ranges!.Metadata.Overlays.IsEmpty).IsTrue();
        _ = await Assert.That(published.Ranges.Routes[0]).IsEqualTo(next.Successors[0]);
        var done = Apply(published, new RangeCatalogCommand(RangeCatalogAction.Release, 20, next, Decision: 19, Cleanup: new HandoffLogPosition(104, 5)));
        _ = await Assert.That(RangeDecisionLedger.Uses(done, Target)).IsFalse();
        var back = new RangeChange(Id(84), Id(85), 1, 1, next.Successors, [Parent with { Id = Id(86), Epoch = 3 }]);
        var returning = Apply(done, new RangeCatalogCommand(RangeCatalogAction.Reserve, 21, back));
        var confirmed = Apply(returning, Commit(22, back) with { Barrier = new HandoffLogPosition(85, 6), Ready = new HandoffLogPosition(105, 5) });
        var returned = Apply(confirmed, new RangeCatalogCommand(RangeCatalogAction.Publish, 23, back, Decision: 23, Applied: new HandoffLogPosition(106, 5)));
        active.ValidateSuccessor(returned);
    }

    /// <summary>A decision alone cannot publish an owner or erase another attempt's fence.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task TransferKeepsActivationEvidence(CancellationToken token)
    {
        var before = Create();
        var reserved = Apply(before, new RangeCatalogCommand(RangeCatalogAction.Reserve, 13, Transfer));
        await VerifySnapshotAsync(reserved, RangeTransitionStage.AwaitingDecision, token);
        Reject(reserved, new RangeCatalogCommand(RangeCatalogAction.Reserve, 13, Split));
        Reject(reserved, new RangeCatalogCommand(RangeCatalogAction.Reserve, 14, Split));
        Reject(reserved, new RangeCatalogCommand(RangeCatalogAction.Abort, 14, Split));
        Reject(reserved, Commit(14, Transfer with { Attempt = Id(40) }));
        Reject(reserved, Commit(14, Transfer) with { Barrier = new HandoffLogPosition(1, 1) });
        Reject(reserved, Commit(14, Transfer) with { Ready = new HandoffLogPosition(2, 2) });
        var decided = Apply(reserved, Commit(14, Transfer));
        await VerifySnapshotAsync(decided, RangeTransitionStage.Committed, token);
        _ = await Assert.That(decided.Ranges!.Routes[0]).IsEqualTo(Parent);
        _ = await Assert.That(decided.Ranges.Metadata.Decisions[0].Decision).IsEqualTo(15UL);
        Reject(decided, new RangeCatalogCommand(RangeCatalogAction.Abort, 15, Transfer));
        Reject(decided, new RangeCatalogCommand(RangeCatalogAction.Release, 15, Transfer, Decision: 15, Cleanup: new HandoffLogPosition(102, 4)));
        Reject(decided, new RangeCatalogCommand(RangeCatalogAction.Publish, 15, Transfer, Decision: 14, Applied: new HandoffLogPosition(82, 5)));
        Reject(decided, new RangeCatalogCommand(RangeCatalogAction.Publish, 15, Transfer, Decision: 15, Applied: new HandoffLogPosition(80, 5)));
        var published = Apply(decided, new RangeCatalogCommand(RangeCatalogAction.Publish, 15, Transfer, Decision: 15, Applied: new HandoffLogPosition(82, 5)));
        await VerifySnapshotAsync(published, RangeTransitionStage.Published, token);
        _ = await Assert.That(published.Ranges!.Routes[0]).IsEqualTo(Transfer.Successors[0]);
        _ = await Assert.That(RangeDecisionLedger.Uses(published, Source)).IsTrue();
        var released = Apply(published, new RangeCatalogCommand(RangeCatalogAction.Release, 16, Transfer, Decision: 15, Cleanup: new HandoffLogPosition(102, 4)));
        await VerifySnapshotAsync(released, null, token);
        _ = await Assert.That(RangeDecisionLedger.Uses(released, Source)).IsFalse();
        _ = await Assert.That(released.Ranges!.Metadata.Decisions[0].Released).IsEqualTo(17UL);
        Reject(released, new RangeCatalogCommand(RangeCatalogAction.Abort, 17, Transfer));
        Reject(released, new RangeCatalogCommand(RangeCatalogAction.Reserve, 17, Transfer));
        _ = await Assert.That(before.Ranges!.Routes[0]).IsEqualTo(Parent);
    }

    private static CatalogCheckpoint Apply(CatalogCheckpoint before, RangeCatalogCommand command)
    {
        var next = RangeDecisionLedger.Apply(before, command, before.Revision + 1, 3);
        if (next.Revision != before.Revision + 1)
            throw new InvalidDataException($"Catalog did not advance on {command.Action} at {before.Revision}.");

        var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
        before.ValidateSuccessor(recovered);
        return recovered;
    }

    private static RangeCatalogCommand Commit(ulong revision, RangeChange change) => new(
        RangeCatalogAction.Commit,
        revision,
        change,
        new HandoffLogPosition(100, 4),
        change.IsTransfer ? new HandoffLogPosition(80, 5) : null,
        new string('a', 64));

    private static CatalogCheckpoint Create(Guid? second = null)
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Id(1), [Node("alpha", 31), Node("bravo", 32), Node("charlie", 33)]);
        var membership = new CatalogMembership(manifest.ClusterId, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var groups = new CatalogGroupDirectory([Placement(Source, Id(8), 2), Placement(second ?? Target, Id(9), 4)], membership, 13);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], []);
        return new CatalogCheckpoint(Id(1), 13, membership)
        {
            Groups = groups,
            Ranges = new RangeCatalogState(8, [Parent], metadata),
        };
    }

    private static RangeGrantFrame CreateGrantRequest(Guid cluster, Guid attempt, RangeGrantDecision reserved) => new()
    {
        Cluster = cluster,
        Group = Source,
        Attempt = attempt,
        Reservation = reserved.Reservation.Index,
        Decision = 0,
        CreditedAt = 0,
    };

    private static RangeGrantFrame CreateGrantResponse(Guid cluster, Guid attempt, RangeGrantDecision reserved, in RangeGrantResult reply) => new()
    {
        Cluster = cluster,
        Group = Source,
        Attempt = attempt,
        Reservation = reserved.Reservation.Index,
        Decision = 0,
        CreditedAt = 0,
        Term = 5,
        Record = reply,
    };

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6100"),
        new Uri($"rediss://{name}.example:7100"));

    private static CatalogGroupPlacement Placement(Guid group, Guid operation, ulong revision) => new(
        new CatalogGroupPlan(operation, group, "alpha", ["alpha", "bravo", "charlie"]),
        revision,
        new CatalogGroupProof(group, operation, 2, 2, 1),
        revision + 1);

    private static Snapshot Snapshot(CatalogCheckpoint state, CancellationToken token)
    {
        var topology = new Topology
        {
            CatalogRevision = state.Revision,
            Ranges = ClusterTopologyReader.ReadRanges(state.Ranges!.Routes, token),
        };
        return new Snapshot(topology, state, string.Empty, token);
    }

    private static async Task VerifyRangePageAsync(CatalogCheckpoint split, CatalogCheckpoint merged, CancellationToken token)
    {
        var first = ClusterTopologyReader.ReadIntervals(split, new PageQuery { Limit = 1, OwnerGroupId = Source }, token);
        var next = new PageQuery { Continuation = first.Continuation, OwnerGroupId = Source };
        _ = await Assert.That(first.Ranges![0].RangeId).IsEqualTo(Left.Id);
        _ = await Assert.That(ClusterTopologyReader.IsValidPage(next, ClusterCollection.Ranges, split.ClusterId)).IsTrue();
        _ = await Assert.That(ClusterTopologyReader.IsValidPage(next, ClusterCollection.Ranges, Id(500))).IsFalse();
        var changed = new PageQuery { Continuation = first.Continuation, OwnerGroupId = Target };
        _ = await Assert.That(ClusterTopologyReader.IsValidPage(changed, ClusterCollection.Ranges, split.ClusterId)).IsFalse();
        _ = await Assert.That(ClusterTopologyReader.MatchesRevision(merged, next)).IsFalse();
        _ = await Assert.That(ClusterTopologyReader.MatchesRevision(split, next)).IsTrue();
        var last = ClusterTopologyReader.ReadIntervals(split, next, token);
        _ = await Assert.That(last.Ranges![0].RangeId).IsEqualTo(Right.Id);
        _ = await Assert.That(last.Continuation).IsNull();
    }

    private static async Task VerifySnapshotAsync(CatalogCheckpoint state, RangeTransitionStage? stage, CancellationToken token)
    {
        var snapshot = Snapshot(state, token);
        _ = await Assert.That(snapshot.ActiveRangeChanges.Length).IsEqualTo(stage == null ? 0 : 1);
        if (stage is { } expected)
            _ = await Assert.That(snapshot.ActiveRangeChanges[0].Stage).IsEqualTo(expected);

        var routes = state.Ranges!.Routes;
        var ranges = snapshot.Topology.Ranges;
        _ = await Assert.That(ranges.Length).IsEqualTo(routes.Length);
        UInt128 end = 0;
        for (var i = 0; i < ranges.Length; i++)
        {
            _ = await Assert.That((UInt128)ranges[i].StartInclusive).IsEqualTo(end);
            _ = await Assert.That(ranges[i].StartInclusive).IsEqualTo(routes[i].Start);
            _ = await Assert.That(ranges[i].EndExclusive).IsEqualTo(routes[i].End);
            _ = await Assert.That(ranges[i].RangeId).IsEqualTo(routes[i].Id);
            _ = await Assert.That(ranges[i].OwnerGroupId).IsEqualTo(routes[i].Owner);
            _ = await Assert.That(ranges[i].OwnershipEpoch).IsEqualTo(routes[i].Epoch);
            end = ranges[i].EndExclusive;
        }

        _ = await Assert.That(end).IsEqualTo(RangeBoundaryCodec.EndOfSpace);
    }

    private static void Reject(CatalogCheckpoint state, RangeCatalogCommand command)
    {
        var bytes = CatalogCheckpointStore.Pack(state);
        var next = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 3);
        if (!bytes.AsSpan().SequenceEqual(CatalogCheckpointStore.Pack(next)))
            throw new InvalidDataException($"Rejected {command.Action} changed the durable catalog at {state.Revision}.");
    }
}
