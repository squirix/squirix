using System;
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Replays the production catalog journal against the range model across a leader-term change.</summary>
public sealed class CatalogRangeConformanceTests
{
    private static readonly Guid Cluster = Id(101);
    private static readonly GenesisManifest Manifest = RangeHostingManifest.Create(Cluster, [Node("n1", 1), Node("n2", 2), Node("n3", 3)], 2);
    private static readonly CatalogGroupPlan Source = RangeGroupAdmission.Initial(Manifest)[0];
    private static readonly CatalogGroupPlan Target = RangeGroupAdmission.Initial(Manifest)[1];

    /// <summary>A mirror confirms admission after restart and persists the new owner before serving it.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task MirrorRetainsPublishedMapAcrossRestart(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-mirror-leader");
        using var mirror = new TempDirectory("catalog-mirror-join");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Manifest, token);
        await using var log = Open(directory);
        await PrepareAsync(log, genesis, directory, token);
        var join = new CatalogJoinStore(mirror, true);
        var request = await join.PrepareAsync(Cluster, Node("n4", 4), token, Manifest.DataReplicaCount);
        await CommitAsync(log, Command(19, 1, CatalogOperation.Admit) with { Join = request, AuthenticatedNode = "n4" }, token);
        var trace = new Trace(log, directory, genesis, Model(), 1);
        var basis = await trace.ReadAsync(token);
        var admission = basis.Membership!.FindReceipt(request, "n4");
        var reply = new CatalogJoinReply(CatalogJoinStatus.Accepted, admission, Manifest, CatalogCheckpointStore.Pack(basis)) { Agreement = request.Agreement };
        var receipt = await join.CompleteAsync(reply, token);
        var store = new CatalogCheckpointStore(mirror, rangeFormat: true);
        var replica = new CatalogJoinedReplica(store, receipt);
        await replica.RestoreAsync(token);
        var move = Transfer(basis.Ranges!.Routes[0], Target.GroupId, 100);
        var reserved = await trace.StepAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 19, move), token);
        await replica.InstallAsync(reply with { Checkpoint = CatalogCheckpointStore.Pack(reserved) }, token);
        var decided = await trace.StepAsync(Commit(move, 30), token);
        await replica.InstallAsync(reply with { Checkpoint = CatalogCheckpointStore.Pack(decided) }, token);
        _ = await Assert.That(replica.Current!.Revision).IsEqualTo(21UL);
        _ = await Assert.That((await store.ReadAsync(token))!.Revision).IsEqualTo(19UL);

        var host = new CatalogHostState(mirror, Manifest, "n4", receipt);
        await host.AuthorizeAsync(token);
        _ = await Assert.That(host.Current!.Revision).IsEqualTo(19UL);
        _ = await Assert.That(host.Serving).IsNull();
        var publish = new RangeCatalogCommand(RangeCatalogAction.Publish, 21, move, Decision: 21, Applied: new HandoffLogPosition(33, 7));
        var published = await trace.StepAsync(publish, token);
        await replica.InstallAsync(reply with { Checkpoint = CatalogCheckpointStore.Pack(published) }, token);
        var restarted = new CatalogHostState(mirror, Manifest, "n4", receipt);
        await restarted.AuthorizeAsync(token);
        _ = await Assert.That(restarted.Current!.Ranges!.Routes[0].Owner).IsEqualTo(Target.GroupId);
        _ = await Assert.That(restarted.Serving).IsNull();
    }

    /// <summary>Partially overlapping two-parent reservations in one append survive replay in either order.</summary>
    /// <param name="reverse">Whether to process the operations in reverse order.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task OverlapSurvivesTermChange(bool reverse, CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-overlap");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Manifest, token);
        var model = Model();
        RangeChange first;
        RangeChange second;
        await using (var log = Open(directory))
        {
            await PrepareAsync(log, genesis, directory, token);
            var state = await new Trace(log, directory, genesis, model, 1).ReadAsync(token);
            var routes = state.Ranges!.Routes;
            var a = Merge(routes[0], routes[1], 170);
            var b = Merge(routes[1], routes[2], 180);
            (first, second) = reverse ? (b, a) : (a, b);
            var start = state.Revision;
            var entries = new[] { Proposal(first, start), Proposal(second, start + 1) };
            var request = new FollowerLogAppendRequest("n1", 1, start, 1, start, entries);
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
            _ = await Assert.That((await log.AdvanceCommitAsync(start + 2, token)).Success).IsTrue();

            // Only the exclusive ordinal claims are projected for geometry. No owner change is modeled.
            var ordinal = reverse ? 1 : 0;
            _ = await Assert.That(model.ReserveRange(ordinal, ordinal + 2, Source.GroupId, Target.GroupId, 3, start + 1)).IsTrue();
            _ = await Assert.That(model.ReserveRange(1 - ordinal, 3 - ordinal, Source.GroupId, Target.GroupId, 3, start + 2)).IsFalse();

            static FollowerLogEntry Proposal(RangeChange change, ulong revision)
            {
                return new FollowerLogEntry(
                    revision + 1,
                    1,
                    CatalogLogCodec.Encode(
                        Command(revision + 1, 1, CatalogOperation.Range) with
                        {
                            Range = new RangeCatalogCommand(RangeCatalogAction.Reserve, revision, change),
                        }));
            }
        }

        await using var reopened = Open(directory);
        await reopened.OpenAsync(token);
        var replay = new Trace(reopened, directory, genesis, model, 2);
        var restored = await replay.ReadAsync(token);
        _ = await Assert.That(model.Accepts(Observe(restored))).IsTrue();
        var claim = Find(restored, first).Reservation;
        await replay.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, second), token);
        await replay.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Abort, 0, second), token);
        await replay.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Commit, 0, second, new HandoffLogPosition(30, 2), Digest: Fence(second, claim + 1, 30)), token);
        await replay.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Publish, 0, second, Decision: claim + 3, Applied: new HandoffLogPosition(31, 4)), token);
        var committed = await replay.StepAsync(new RangeCatalogCommand(RangeCatalogAction.Commit, 0, first, new HandoffLogPosition(32, 2), Digest: Fence(first, claim, 32)), token);
        foreach (var i in new[] { reverse ? 1 : 0, reverse ? 2 : 1 })
        {
            _ = await Assert.That(model.Begin(i, claim, 0, claim)).IsTrue();
            _ = await Assert.That(model.Decide(i, claim, claim)).IsTrue();
        }

        _ = await Assert.That(model.Accepts(Observe(committed))).IsTrue();
        _ = await Assert.That(Observe(committed)[reverse ? 0 : 2]).IsEqualTo(Stable(reverse ? 0 : 2));
    }

    /// <summary>Compaction preserves the epoch fence when a range returns to its original owner.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RecycledSlotRejectsOldAttempt(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-recycled");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Manifest, token);
        var model = Model();
        RangeChange first;
        await using (var log = Open(directory))
        {
            await PrepareAsync(log, genesis, directory, token);
            var trace = new Trace(log, directory, genesis, model, 1);
            first = Transfer((await trace.ReadAsync(token)).Ranges!.Routes[0], Target.GroupId, 210);
            await trace.ReserveAsync(first, 0, token);
            await trace.DecideAsync(first, 0, 30, token);
            await trace.PublishAsync(first, 0, 30, token);
            var back = Transfer(first.Successors[0], Source.GroupId, 220);
            await trace.ReserveAsync(back, 0, token);
            await trace.DecideAsync(back, 0, 40, token);
            await trace.PublishAsync(back, 0, 40, token);
            var replica = new CatalogReplicaState(trace.Store, genesis, log);
            await replica.RecoverAsync(token);
            await Trace.CompactAsync(log, replica, token);
        }

        File.Delete(Path.Join(directory, CatalogCheckpointStore.FirstName));
        File.Delete(Path.Join(directory, CatalogCheckpointStore.SecondName));
        await using var reopened = Open(directory);
        await reopened.OpenAsync(token);
        var next = new Trace(reopened, directory, genesis, model, 2);
        var restored = await next.ReadAsync(token);
        _ = await Assert.That(Observe(restored)[0]).IsEqualTo(Stable(0) with { Epoch = 5 });
        foreach (var item in restored.Ranges!.Metadata.Decisions)
            _ = await Assert.That(item.Released).IsGreaterThan(0UL);
        await next.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, first), token);
        var fresh = Transfer(restored.Ranges.Routes[0], Target.GroupId, 230);
        await next.ReserveAsync(fresh, 0, token);
        await next.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, first), token);
        await next.RejectAsync(Commit(first, 50), token);
        await next.RejectAsync(
            new RangeCatalogCommand(RangeCatalogAction.Publish, 0, first, Decision: Find(restored, first).Decision, Applied: new HandoffLogPosition(53, 7)),
            token);
        var current = await next.ReadAsync(token);
        var reservation = Find(current, fresh).Reservation;
        _ = await Assert.That(Observe(current)[0]).IsEqualTo(new SlotRangeObservation(0, Source.GroupId, 5, reservation, 0, reservation, false));
    }

    /// <summary>Recovers the exact published map without applying a later uncommitted release.</summary>
    /// <param name="cut">Last committed revision, before or at the periodic checkpoint.</param>
    /// <param name="compact">Whether a Raft snapshot replaces the retained prefix.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(21, false)]
    [Arguments(23, false)]
    [Arguments(23, true)]
    [Arguments(24, false)]
    public async Task PeriodicCheckpointRetainsHandoff(int cut, bool compact, CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-handoff-checkpoint");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Manifest, token);
        var store = new CatalogCheckpointStore(directory, rangeFormat: true);
        var revision = ulong.CreateChecked(cut);
        byte[] expected;
        await using (var log = Open(directory))
        {
            await PrepareAsync(log, genesis, directory, token);
            var replica = new CatalogReplicaState(store, genesis, log);
            await replica.RecoverAsync(token);
            var first = await Trace.ApplyTransfersAsync(log, replica, revision, token);
            expected = CatalogCheckpointStore.Pack(replica.Current!);
            _ = await Assert.That((await store.ReadAsync(token))!.Revision).IsEqualTo(cut == 24 ? 24UL : 18UL);
            if (compact)
                await Trace.CompactAsync(log, replica, token);

            var release = new RangeCatalogCommand(RangeCatalogAction.Release, revision, first, Decision: 20, Cleanup: new HandoffLogPosition(34, 7));
            var pending = Command(revision + 1, 2, CatalogOperation.Range) with { Range = release };
            var entry = new FollowerLogEntry(pending.Index, pending.Term, CatalogLogCodec.Encode(pending));
            var request = new FollowerLogAppendRequest("n2", 2, revision, 1, revision, new[] { entry });
            _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        }

        await using var reopened = Open(directory);
        await reopened.OpenAsync(token);
        var status = await reopened.GetStatusAsync(token);
        _ = await Assert.That((status.CommitIndex, status.LastAppliedIndex, status.LastLogIndex)).IsEqualTo((revision, revision, revision + 1));
        var recovered = await store.ReplayCommittedAsync(reopened, genesis, token);
        _ = await Assert.That(CatalogCheckpointStore.Pack(recovered!).AsSpan().SequenceEqual(expected)).IsTrue();
        _ = await Assert.That((await store.ReadAsync(token))!.Revision).IsEqualTo(revision);
    }

    /// <summary>A replacement leader recovers a published prefix and an independent, reserved neighbor.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ReplayedRangeTraceMatchesModel(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-range-conformance");
        var genesis = await new CatalogGenesisStore(directory).AuthorizeAsync("n1", Manifest, token);
        var model = Model();
        var (first, neighbor) = await PublishPrefixAsync(directory, genesis, model, token);

        await using var reopened = Open(directory);
        await reopened.OpenAsync(token);
        var next = new Trace(reopened, directory, genesis, model, 2);
        var resumed = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(await next.ReadAsync(token)));
        _ = await Assert.That(model.Accepts(Observe(resumed))).IsTrue();
        _ = await Assert.That(Find(resumed, first).Published).IsEqualTo(model.Current(0).Cursor);
        _ = await Assert.That(Find(resumed, neighbor).Reservation).IsEqualTo(model.Current(1).Attempt);
        var tail = Transfer(first.Parents[0], Target.GroupId, 120) with { Plan = first.Plan, After = first.Through };
        await next.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, tail with { After = null }), token);
        await next.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, neighbor), token);
        await next.ReserveAsync(tail, 0, token);
        await next.DecideAsync(tail, 0, 40, token);
        await next.PublishAsync(tail, 0, 40, token);
        await next.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, first), token);
        await next.RejectAsync(
            new RangeCatalogCommand(RangeCatalogAction.Publish, 0, tail, Decision: Find(await next.ReadAsync(token), tail).Decision, Applied: new HandoffLogPosition(48, 7)),
            token);
        await next.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, neighbor), token);
        await next.RejectAsync(Commit(neighbor with { Attempt = tail.Attempt }, 50), token);
        await next.DecideAsync(neighbor, 1, 50, token);
        await next.RejectAsync(
            new RangeCatalogCommand(RangeCatalogAction.Publish, 0, neighbor, Decision: Find(await next.ReadAsync(token), tail).Decision, Applied: new HandoffLogPosition(53, 7)),
            token);
        await next.PublishAsync(neighbor, 1, 50, token);
        var routesAfter = (await next.ReadAsync(token)).Ranges!.Routes;
        await next.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, Merge(routesAfter[1], routesAfter[2], 140)), token);
        var final = Observe(await next.ReadAsync(token));
        _ = await Assert.That(final[0].Owner == Target.GroupId && final[1].Owner == Target.GroupId && final[2] == Stable(2)).IsTrue();
        final[2] = final[2] with { Owner = Target.GroupId, Epoch = 4 };
        _ = await Assert.That(model.Accepts(final)).IsFalse();
    }

    private static CatalogLogCommand Command(ulong index, ulong term, CatalogOperation operation) =>
        new(CatalogLogCommand.RangeVersion, Cluster, index, term, operation, null, null, null);

    private static RangeCatalogCommand Commit(RangeChange change, ulong index) => new(
        RangeCatalogAction.Commit,
        0,
        change,
        new HandoffLogPosition(index, 7),
        new HandoffLogPosition(index + 2, 7),
        new string('a', 64));

    private static async Task CommitAsync(FollowerLog log, CatalogLogCommand command, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token);
        var entry = new FollowerLogEntry(command.Index, command.Term, CatalogLogCodec.Encode(command));
        var request = new FollowerLogAppendRequest(command.Term == 1 ? "n1" : "n2", command.Term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(command.Index, token)).Success).IsTrue();
    }

    private static string Fence(RangeChange change, ulong reservation, ulong position) => new RangeGeometryRecord(
        Cluster,
        change,
        reservation,
        RangeGeometryStep.Fence,
        new HandoffLogPosition(position, 2),
        new HandoffLogPosition(position, 2)).FenceDigest();

    private static RangeDecision Find(CatalogCheckpoint state, RangeChange change)
    {
        foreach (var item in state.Ranges!.Metadata.Decisions)
        {
            if (item.Change.SameAs(change))
                return item;
        }

        throw new InvalidDataException("Missing committed range attempt.");
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static RangeChange Merge(in RangeRoute left, in RangeRoute right, int seed) => new(
        Id(seed),
        Id(seed + 1),
        1,
        1,
        [left, right],
        [left with { Id = Id(seed + 2), End = right.End, Epoch = Math.Max(left.Epoch, right.Epoch) + 1 }]);

    private static SlotRangeTrace Model() => new([Stable(0), Stable(1), Stable(2)]);

    private static CatalogNodeIdentity Node(string name, int incarnation) => new(
        name,
        Id(incarnation),
        new Uri($"https://{name}.example:5100"),
        new Uri($"https://{name}.example:6000"),
        new Uri($"rediss://{name}.example:7200"));

    private static SlotRangeObservation[] Observe(CatalogCheckpoint state)
    {
        var ranges = state.Ranges!;
        var result = new SlotRangeObservation[3];
        for (var i = 0; i < result.Length; i++)
        {
            var route = ranges.Routes[i];
            ulong claim = 0, cursor = 0, attempt = 0;
            var decided = false;
            foreach (var item in ranges.Metadata.Decisions)
            {
                if (!item.Change.Parents.AsSpan().Contains(route) || item.Aborted)
                    continue;
                if (claim == 0)
                    claim = item.Reservation;
                if (item.Published != 0)
                {
                    cursor = item.Published;
                }
                else if (item.Change.IsTransfer || item.Decision != 0)
                {
                    attempt = item.Reservation;
                    decided = item.Decision != 0;
                }
            }

            result[i] = new SlotRangeObservation(i, route.Owner, route.Epoch, claim, cursor, attempt, decided);
        }

        return result;
    }

    private static FollowerLog Open(string directory) => new(
        directory,
        CatalogLogCommand.GroupId,
        GroupComposition.Create(CatalogLogCommand.GroupId),
        NullLogger<FollowerLog>.Instance,
        TimeProvider.System);

    private static async Task PrepareAsync(FollowerLog log, CatalogGenesisFile genesis, string directory, CancellationToken token)
    {
        await log.OpenSeededAsync(token);
        await CommitAsync(log, Command(1, 1, CatalogOperation.Genesis) with { GenesisDigest = genesis.Digest }, token);
        await CommitAsync(log, Command(2, 1, CatalogOperation.DeclareGroup) with { Plan = Source }, token);
        await CommitAsync(log, Command(3, 1, CatalogOperation.DeclareGroup) with { Plan = Target }, token);
        await CommitAsync(log, Command(4, 1, CatalogOperation.GroupReady) with { Proof = new CatalogGroupProof(Source.GroupId, Source.OperationId, 2, 2, 1) }, token);
        await CommitAsync(log, Command(5, 1, CatalogOperation.GroupReady) with { Proof = new CatalogGroupProof(Target.GroupId, Target.OperationId, 2, 2, 1) }, token);
        var trace = new Trace(log, directory, genesis, Model(), 1);
        var state = await trace.StepAsync(
            new RangeCatalogCommand(
                RangeCatalogAction.Initial,
                0,
                Owners: [Source.GroupId, Target.GroupId],
                Ids: [RangeGroupAllocation.InitialRangeId(Cluster, 0), RangeGroupAllocation.InitialRangeId(Cluster, 1)]),
            token);

        // Split the founder twice on each path so three neighboring parents have equal epochs.
        foreach (var ordinal in new[] { 0, 1, 0 })
        {
            var parent = state.Ranges!.Routes[ordinal];
            var middle = (ulong)((parent.Start + parent.End) / 2);
            var seed = 300 + int.CreateChecked(state.Revision);
            RangeRoute[] successors =
            [
                parent with { End = middle, Epoch = parent.Epoch + 1, Id = Id(seed + 2) },
                parent with { Start = middle, Epoch = parent.Epoch + 1, Id = Id(seed + 3) },
            ];
            var change = new RangeChange(Id(seed), Id(seed + 1), 1, 1, [parent], [.. successors]);
            var claim = await trace.StepAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, change), token);
            var index = claim.Revision;
            var decision = await trace.StepAsync(
                new RangeCatalogCommand(RangeCatalogAction.Commit, 0, change, new HandoffLogPosition(index, 2), Digest: Fence(change, index, index)),
                token);
            var publish = await trace.StepAsync(
                new RangeCatalogCommand(RangeCatalogAction.Publish, 0, change, Decision: decision.Revision, Applied: new HandoffLogPosition(index + 1, 2)),
                token);
            _ = await Assert.That(publish.Ranges!.Revision).IsEqualTo(publish.Revision);
            state = await trace.StepAsync(
                new RangeCatalogCommand(RangeCatalogAction.Release, 0, change, Decision: decision.Revision, Cleanup: new HandoffLogPosition(index + 2, 2)),
                token);
            _ = await Assert.That(Find(state, change).Released).IsEqualTo(state.Revision);
        }

        _ = await Assert.That(Model().Accepts(Observe(state))).IsTrue();
    }

    private static async Task<(RangeChange First, RangeChange Neighbor)> PublishPrefixAsync(
        string directory,
        CatalogGenesisFile genesis,
        SlotRangeTrace model,
        CancellationToken token)
    {
        RangeChange first;
        RangeChange neighbor;
        await using (var log = Open(directory))
        {
            await PrepareAsync(log, genesis, directory, token);
            var replay = new Trace(log, directory, genesis, model, 1);
            var routes = (await replay.ReadAsync(token)).Ranges!.Routes;
            first = Transfer(routes[0], Target.GroupId, 100) with { Through = Trace.Boundary(routes[0]) };
            neighbor = Transfer(routes[1], Target.GroupId, 110);
            await replay.ReserveAsync(first, 0, token);
            await replay.ReserveAsync(neighbor, 1, token);
            await replay.DecideAsync(first, 0, 30, token);
            var checkpoint = await replay.ReadAsync(token);
            await Trace.VerifyPressureAsync();
            var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(checkpoint));
            var decided = Find(recovered, first);
            var pending = Find(recovered, neighbor);
            _ = await Assert.That(decided.Change.SameAs(first)).IsTrue();
            _ = await Assert.That(decided with { Change = first }).IsEqualTo(Find(checkpoint, first) with { Change = first });
            var decidedPriority = Convert.ToInt32(RangeBatchScheduler.Classify(decided.Decision, false), CultureInfo.InvariantCulture);
            var pendingPriority = Convert.ToInt32(RangeBatchScheduler.Classify(pending.Decision, false), CultureInfo.InvariantCulture);
            _ = await Assert.That((decidedPriority, pendingPriority)).IsEqualTo((0, 1));
            _ = await Assert.That(model.Accepts(Observe(recovered))).IsTrue();
            await replay.RejectAsync(new RangeCatalogCommand(RangeCatalogAction.Publish, 0, first, Decision: decided.Decision, Applied: decided.Ready), token);
            await replay.PublishAsync(first, 0, 30, token);
        }

        return (first, neighbor);
    }

    private static SlotRangeObservation Stable(int slot) => new(slot, Source.GroupId, 3, 0, 0, 0, false);

    private static RangeChange Transfer(in RangeRoute parent, Guid target, int seed) => new(
        Id(seed),
        Id(seed + 1),
        1,
        1,
        [parent],
        [parent with { Id = Id(seed + 2), Owner = target, Epoch = parent.Epoch + 1 }]);

    private sealed class Trace
    {
        private readonly CatalogGenesisFile _genesis;
        private readonly FollowerLog _log;
        private readonly SlotRangeTrace _model;
        private readonly ulong _term;

        internal Trace(FollowerLog log, string directory, CatalogGenesisFile genesis, SlotRangeTrace model, ulong term)
        {
            _log = log;
            _genesis = genesis;
            _model = model;
            _term = term;
            Store = new CatalogCheckpointStore(directory, rangeFormat: true);
        }

        internal CatalogCheckpointStore Store { get; }

        internal static async Task<RangeChange> ApplyTransfersAsync(FollowerLog log, CatalogReplicaState replica, ulong cut, CancellationToken token)
        {
            var routes = replica.Current!.Ranges!.Routes;
            var first = Transfer(routes[0], Target.GroupId, 100);
            var neighbor = Transfer(routes[1], Target.GroupId, 110);
            RangeCatalogCommand[] steps =
            [
                new(RangeCatalogAction.Reserve, 18, first),
                Commit(first, 30) with { ExpectedRevision = 19 },
                new(RangeCatalogAction.Publish, 20, first, Decision: 20, Applied: new HandoffLogPosition(33, 7)),
                new(RangeCatalogAction.Reserve, 21, neighbor),
                Commit(neighbor, 40) with { ExpectedRevision = 22 },
                new(RangeCatalogAction.Publish, 23, neighbor, Decision: 23, Applied: new HandoffLogPosition(43, 7)),
            ];
            foreach (var step in steps)
            {
                var index = step.ExpectedRevision + 1;
                var command = Command(index, 1, CatalogOperation.Range) with { Range = step };
                await CommitAsync(log, command, token);
                await replica.ApplyAsync(index, CatalogLogCodec.Encode(command), token);
                if (index == cut)
                    break;
            }

            _ = await Assert.That(Find(replica.Current, first).Published).IsEqualTo(21UL);
            if (cut >= 23)
                _ = await Assert.That(Find(replica.Current, neighbor).Decision).IsEqualTo(23UL);

            return first;
        }

        internal static HandoffBoundary Boundary(in RangeRoute route)
        {
            for (var i = 0; i < 4096; i++)
            {
                var key = "prefix-" + i.ToString(CultureInfo.InvariantCulture);
                var hash = RangePartitioner.Hash(key);
                if (hash >= route.Start && hash < route.End)
                    return HandoffBoundary.FromKey("default", Encoding.UTF8.GetBytes(key));
            }

            throw new InvalidOperationException("No cursor found in the initial interval.");
        }

        internal static async Task CompactAsync(FollowerLog log, CatalogReplicaState replica, CancellationToken token)
        {
            var (outcome, cut) = await log.CaptureCompactionAsync((await log.GetStatusAsync(token)).CommitIndex, token);
            _ = await Assert.That(outcome).IsEqualTo(GroupCompactionOutcome.Compacted);
            var capture = cut!.Value;
            var initial = capture.Snapshot;
            capture = capture with { Snapshot = replica.AttachImage(in initial)!.Value };
            using var publication = (await log.PrepareCompactionAsync(capture, token))!;
            _ = await Assert.That(await log.CompactPreparedAsync(capture, publication, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        internal static async Task VerifyPressureAsync()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.UnixEpoch);
            var throttle = new CatalogHandoffThrottle(4, clock);
            throttle.Observe(false, HandoffPressure.Foreground | HandoffPressure.Storage | HandoffPressure.Quorum);
            var paused = new CatalogHandoffThrottle(0, clock);
            paused.Observe(false, HandoffPressure.None);
            _ = await Assert.That(throttle.KeyBudget < HandoffFields.MaximumPlannedKeys && !paused.CanStart).IsTrue();
        }

        internal async Task DecideAsync(RangeChange change, int ordinal, ulong index, CancellationToken token)
        {
            var state = await StepAsync(Commit(change, index), token);
            _ = await Assert.That(_model.Decide(ordinal, _model.Current(ordinal).Claim, Find(state, change).Reservation)).IsTrue();
            _ = await Assert.That(_model.Accepts(Observe(state))).IsTrue();
        }

        internal async Task PublishAsync(RangeChange change, int ordinal, ulong index, CancellationToken token)
        {
            var prior = Find(await ReadAsync(token), change);
            var state = await StepAsync(
                new RangeCatalogCommand(RangeCatalogAction.Publish, 0, change, Decision: prior.Decision, Applied: new HandoffLogPosition(index + 3, 7)),
                token);
            _ = await Assert.That(_model.Publish(ordinal, _model.Current(ordinal).Claim, prior.Reservation, state.Revision, change.Through == null)).IsTrue();
            _ = await Assert.That(_model.Accepts(Observe(state))).IsTrue();
            var released = await StepAsync(
                new RangeCatalogCommand(RangeCatalogAction.Release, 0, change, Decision: prior.Decision, Cleanup: new HandoffLogPosition(index + 4, 7)),
                token);
            _ = await Assert.That(Find(released, change).Released).IsEqualTo(released.Revision);
            _ = await Assert.That(_model.Accepts(Observe(released))).IsTrue();
        }

        internal Task<CatalogCheckpoint> ReadAsync(CancellationToken token) => Store.ReplayCommittedAsync(_log, _genesis, token)!;

        internal async Task RejectAsync(RangeCatalogCommand command, CancellationToken token)
        {
            var before = await ReadAsync(token);
            var current = await StepAsync(command, token);
            _ = await Assert.That(CatalogCheckpointStore.Pack(current with { Revision = before.Revision }).AsSpan().SequenceEqual(CatalogCheckpointStore.Pack(before))).IsTrue();
            _ = await Assert.That(_model.Accepts(Observe(current))).IsTrue();
        }

        internal async Task ReserveAsync(RangeChange change, int ordinal, CancellationToken token)
        {
            var state = await StepAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, 0, change), token);
            var parent = change.Parents[0];
            if (change.After == null)
                _ = await Assert.That(_model.ReserveRange(ordinal, ordinal + 1, parent.Owner, change.Successors[0].Owner, parent.Epoch, state.Revision)).IsTrue();
            var current = _model.Current(ordinal);
            _ = await Assert.That(_model.Begin(ordinal, current.Claim, current.Cursor, state.Revision)).IsTrue();
            _ = await Assert.That(_model.Accepts(Observe(state))).IsTrue();
        }

        internal async Task<CatalogCheckpoint> StepAsync(RangeCatalogCommand action, CancellationToken token)
        {
            var prior = (await _log.GetStatusAsync(token)).LastLogIndex;
            await CommitAsync(_log, Command(prior + 1, _term, CatalogOperation.Range) with { Range = action with { ExpectedRevision = prior } }, token);
            var current = await ReadAsync(token);
            _ = await Assert.That(current.Revision).IsEqualTo(prior + 1);
            return current;
        }
    }
}
