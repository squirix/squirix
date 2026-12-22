using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Local RF3 elections and durable participant logs. The harness delivers appends and reduces catalog decisions.</summary>
public sealed partial class RangeHandoffElectionTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Metadata = Id(90);
    private static readonly Guid A = Id(2);
    private static readonly Guid B = Id(3);
    private static readonly Guid C = Id(4);
    private static readonly Guid D = Id(5);
    private static readonly RangeRoute Left = new(Id(6), 0, 1UL << 63, A, 1);
    private static readonly RangeRoute Right = new(Id(7), 1UL << 63, RangeBoundaryCodec.EndOfSpace, C, 1);
    private static readonly RangeChange First = Move(10, Left, B);
    private static readonly RangeChange Back = Move(20, First.Successors[0], A);
    private static readonly RangeChange Independent = Move(30, Right, D);

    /// <summary>A replacement resumes the committed chunk while a disjoint move can complete without that leader.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public Task ReplacesTargetDuringConcurrentMoves(CancellationToken token) =>
        ExerciseConcurrentMovesAsync(false, false, token);

    /// <summary>Two live reservations involve the same failing voter group in opposite roles or as both targets.</summary>
    /// <param name="reverse">Move A to B while moving B to A, or move C to A while moving B to A.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public Task ReplacesSharedLeaderDuringConcurrentMoves(bool reverse, CancellationToken token) =>
        ExerciseConcurrentMovesAsync(true, reverse, token);

    [Test]
    public Task PausedCatalogRecoversAndDrainsAfterElection(CancellationToken token) =>
        ExerciseConcurrentMovesAsync(false, false, token, pause: true);

    private static async Task ExerciseConcurrentMovesAsync(bool shared, bool reverse, CancellationToken token, bool pause = false)
    {
        using var root = new TempDirectory("range-election");
        await using var control = new Group(root, Metadata);
        await control.StartAsync(token);
        await using var a = new Group(root, A);
        await using var b = new Group(root, B);
        await using var c = new Group(root, C);
        await using var d = new Group(root, D);
        var groups = new Dictionary<Guid, Group> { [A] = a, [B] = b, [C] = c, [D] = d };
        foreach (var group in groups.Values)
            await group.StartAsync(token);

        var clock = new FakeTimeProvider();
        var scheduler = new RangeBatchScheduler(clock, 2);
        var catalog = Create();
        var projection = new ElectionProjection(catalog, control, a, b, c, d);
        var received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var peers = new RangeHandoffDriver.Peers(
            (group, id, _) => Task.FromResult(groups[group].Read(id)), AppendAsync,
            (command, _) => ApplyAsync(command.Range!),
            (_, _) => Task.FromResult<Stream>(new MemoryStream(new byte[HandoffFields.ImageChunkBytes + 1], writable: false)));
        var driver = new RangeHandoffDriver(scheduler, "a", peers);
        await ReserveAsync(First);
        await DrainAsync(First);
        _ = await Assert.That(catalog.Ranges!.Routes[0]).IsEqualTo(First.Successors[0]);

        clock.Advance(TimeSpan.FromSeconds(1));
        scheduler.Observe(true, HandoffPressure.None);
        var other = shared ? Move(30, Right, A) : Independent;
        if (reverse)
        {
            await ReserveAsync(other);
            await DrainAsync(other);
            other = Move(70, other.Successors[0], B);
        }

        // X03. With no competing claim, the only difference from the accepted move is the skipped cursor.
        var skipped = Back with { After = FirstBoundary() };
        var skip = new RangeCatalogCommand(RangeCatalogAction.Reserve, catalog.Revision, skipped);
        var rejected = await control.DecideAsync(catalog, skip, token);
        _ = await Assert.That(rejected.Revision).IsEqualTo(catalog.Revision);
        _ = await Assert.That(RangeHandoffProof.Find(rejected, RangeHandoffProof.Identity(Cluster, skipped))).IsNull();
        await ReserveAsync(Back);
        await ReserveAsync(other);
        var stale = new RangeCatalogCommand(RangeCatalogAction.Abort, catalog.Revision, Back);
        await AdvanceAsync(Back);
        var held = AdvanceAsync(Back);
        try
        {
            if (await Task.WhenAny(received.Task, held).WaitAsync(token) == held)
            {
                await held;
                throw new InvalidOperationException("The first chunk was not held.");
            }

            if (shared)
            {
                await AdvanceAsync(other);
                var heldSource = groups[other.Parents[0].Owner].Read(RangeHandoffProof.Identity(Cluster, other));
                _ = await Assert.That(heldSource!.Step).IsEqualTo(RangeTransferStep.Freeze);
                _ = await Assert.That(held.IsCompleted).IsFalse();
            }

            if (pause)
            {
                var previous = catalog.Ranges!.Metadata.Policy;
                await ApplyAsync(new(RangeCatalogAction.Policy, catalog.Revision, Policy: previous with { Paused = true, Concurrency = 1 }));
                _ = await Assert.That(catalog.Ranges.Metadata.Policy.Paused).IsTrue();
                _ = await Assert.That(RangeHandoffWorker.Pending(catalog).Count).IsEqualTo(2);
                // The held chunk occupies the only permit. Restore the second drain lane while
                // keeping new proposals paused, and require the independent move to finish.
                _ = await Assert.That(await driver.AdvanceAsync(catalog, RangeHandoffWorker.Pending(catalog), token)).IsFalse();
                var stopped = catalog.Ranges.Metadata.Policy;
                await ApplyAsync(new(RangeCatalogAction.Policy, catalog.Revision, Policy: stopped with { Concurrency = 2 }));
                _ = await Assert.That(catalog.Ranges.Metadata.Policy.Paused).IsTrue();
            }

            ulong oldTerm = a.Term;
            await a.IsolateAsync(token);
            _ = await Assert.That(a.Authorized).IsFalse();
            var frozen = RangeHandoffProof.Identity(Cluster, Back);
            _ = await Assert.That(() => a.Read(frozen)).Throws<InvalidOperationException>();
            if (shared)
                await a.ReplaceAsync(token);
            await DrainAsync(other);
            _ = await Assert.That(held.IsCompleted).IsFalse();
            await control.IsolateAsync(token);
            await control.ReplaceAsync(token);
            catalog = await control.RecoverCatalogAsync(token);
            _ = await Assert.That(catalog.Ranges!.Metadata.Policy.Paused).IsEqualTo(pause);
            var unchanged = await control.DecideAsync(catalog, stale, token);
            _ = await Assert.That(unchanged.Revision).IsEqualTo(catalog.Revision);
            var conflict = new RangeCatalogCommand(RangeCatalogAction.Reserve, catalog.Revision, Move(60, First.Successors[0], D));
            _ = await Assert.That((await control.DecideAsync(catalog, conflict, token)).Revision).IsEqualTo(catalog.Revision);
            _ = await Assert.That(RangeHandoffProof.Find(catalog, RangeHandoffProof.Identity(Cluster, skipped))).IsNull();
            _ = await Assert.That(RangeHandoffWorker.Pending(catalog).Count).IsEqualTo(1);
            _ = await Assert.That(catalog.Ranges!.Routes[0]).IsEqualTo(First.Successors[0]);
            _ = await Assert.That(catalog.Ranges.Routes[1]).IsEqualTo(other.Successors[0]);
            if (!shared)
                await a.ReplaceAsync(token);
            _ = await Assert.That(a.Term).IsGreaterThan(oldTerm);
            _ = await Assert.That(a.Read(frozen)!.Sequence).IsEqualTo(1);
        }
        finally
        {
            lost.SetResult();
            _ = await Assert.That(async () => await held).Throws<IOException>();
        }

        await DrainAsync(Back);
        _ = await Assert.That(catalog.Ranges!.Routes[0]).IsEqualTo(Back.Successors[0]);
        _ = await Assert.That(catalog.Ranges.Routes[1]).IsEqualTo(other.Successors[0]);
        _ = await Assert.That(RangeHandoffWorker.Pending(catalog).Count).IsEqualTo(0);
        var final = a.Read(RangeHandoffProof.Identity(Cluster, Back))!;
        _ = await Assert.That(final.Step).IsEqualTo(RangeTransferStep.Publish);
        _ = await Assert.That(final.Sequence).IsEqualTo(2);
        _ = await Assert.That(final.Position.Term).IsEqualTo(a.Term);
        if (pause)
        {
            var stopped = catalog.Ranges.Metadata.Policy;
            _ = await Assert.That(stopped.Paused).IsTrue();
            await ApplyAsync(new(RangeCatalogAction.Policy, catalog.Revision, Policy: stopped with { Paused = false }));
            var replay = await control.RecoverCatalogAsync(token);
            _ = await Assert.That(replay.Ranges!.Metadata.Policy.Paused).IsFalse();
            _ = await Assert.That(replay.Ranges.Metadata.Policy.Revision).IsEqualTo(catalog.Revision);
            _ = await Assert.That(RangeHandoffWorker.Pending(replay).Count).IsEqualTo(0);
        }

        await projection.VerifyAsync(pause ? 35 : reverse ? 40 : 32, true);

        async Task<CatalogCheckpoint> ApplyAsync(RangeCatalogCommand command)
        {
            var next = await control.DecideAsync(catalog, command, token);
            if (next.Revision <= catalog.Revision)
                throw new InvalidDataException("A catalog compare-and-set was refused.");
            catalog.ValidateSuccessor(next);
            return catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
        }

        Task<CatalogCheckpoint> ReserveAsync(RangeChange change) => ApplyAsync(new(RangeCatalogAction.Reserve, catalog.Revision, change));

        async Task DrainAsync(RangeChange change)
        {
            for (int i = 0; i < 10; i++)
            {
                if (RangeHandoffProof.Find(catalog, RangeHandoffProof.Identity(Cluster, change)) is { Released: > 0 })
                    return;
                await AdvanceAsync(change);
            }

            throw new InvalidDataException("Transfer did not release its reservation.");
        }

        async Task AdvanceAsync(RangeChange change)
        {
            foreach (var work in RangeHandoffWorker.Pending(catalog))
            {
                if (work.Identity.Attempt == change.Attempt && await driver.AdvanceAsync(catalog, [work], token))
                    return;
            }

            throw new InvalidDataException("Expected progress on a reserved range.");
        }

        async Task<RangeTransferRecord> AppendAsync(RangeTransferRecord command, bool precopy, CancellationToken cancellation)
        {
            var group = groups[command.Group];
            var position = new HandoffLogPosition(group.Index + 1, group.Term);
            var record = command with
            {
                Position = position,
                Freeze = command.Step == RangeTransferStep.Freeze ? position : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? position : command.Seal,
            };
            var decision = RangeHandoffProof.Find(catalog, command.Identity)!;
            if (!RangeHandoffProof.Matches(decision, record, true))
                throw new InvalidDataException("Missing committed catalog evidence.");
            await group.AppendAsync(record, cancellation);
            if (record.Identity.Attempt == Back.Attempt && record is { Step: RangeTransferStep.Chunk, Sequence: 0 })
            {
                received.SetResult();
                await lost.Task.WaitAsync(cancellation);
                throw new IOException("The old target response was lost.");
            }

            return record;
        }
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    private static RangeChange Move(int id, RangeRoute parent, Guid target) => new(Id(id), Id(id + 1), 1, 1, [parent],
        [parent with { Id = Id(id + 2), Owner = target, Epoch = parent.Epoch + 1 }]);

    private static CatalogCheckpoint Create()
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("a"), Node("b"), Node("c")]);
        var membership = new CatalogMembership(Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, rangeFormat: true);
        var groups = new CatalogGroupDirectory([Placement(A, 2), Placement(B, 4), Placement(C, 6), Placement(D, 8)], membership, 10);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 2), [], [], []);
        return new CatalogCheckpoint(Cluster, 10, null, membership) { Groups = groups, Ranges = new RangeCatalogState(10, [Left, Right], metadata) };
    }

    private static CatalogGroupPlacement Placement(Guid group, int index) =>
        new(new CatalogGroupPlan(Id(40 + index), group, "a", ["a", "b", "c"]), (ulong)index,
            new CatalogGroupProof(group, Id(40 + index), 2, 2, 1), (ulong)index + 1);

    private static CatalogNodeIdentity Node(string name) =>
        new(name, Id(name[0]), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));

    private sealed partial class Group : IReplicaVoteGateway, IReplicaLeadership, IAsyncDisposable
    {
        private static readonly string[] Members = ["a", "b", "c"];
        private static readonly ElectionTimerOptions Options = new()
        {
            ElectionTimeout = TimeSpan.FromMilliseconds(500),
            HeartbeatInterval = TimeSpan.FromMilliseconds(100),
            MaxJitter = TimeSpan.Zero,
            VoteRpcTimeout = TimeSpan.FromMilliseconds(250),
            JitterSeed = 11UL,
        };

        private readonly Guid _id;
        private readonly FollowerLog[] _logs = new FollowerLog[3];
        private readonly FakeTimeProvider _clock = new();
        private RangeTransferReplay _replay;
        private ReplicaGroupState _state = null!;
        private ReplicaGroupElection _driver = null!;
        private int _leader;
        private ulong _lastTerm;
        private bool _isolated;

        internal Group(string root, Guid id)
        {
            _id = id;
            _replay = new RangeTransferReplay(Cluster, id, 1);
            for (int i = 0; i < Members.Length; i++)
                _logs[i] = OpenMember(root, i);
        }

        private FollowerLog OpenMember(string root, int index) =>
            new(Path.Combine(root, Members[index]), Key, GroupComposition.Create(Key),
                NullLogger<FollowerLog>.Instance, new FollowerLogOptions
                {
                    LocalNodeId = Members[index],
                    TimeProvider = TimeProvider.System,
                    ShutdownTimeProvider = TimeProvider.System,
                }, Cluster);

        internal async Task ReplaceAfterReopenAsync(string root, CancellationToken token)
        {
            await IsolateAsync(token);
            await _logs[1].DisposeAsync();
            _logs[1] = OpenMember(root, 1);
            await _logs[1].OpenAsync(token);
            await ReplaceAsync(token);
        }

        internal ulong Index { get; private set; }

        internal ulong Term { get; private set; } = 1;

        internal bool Authorized => _state.HasAuthority;

        private string Key => _id == Metadata ? CatalogLogCommand.GroupId : _id.ToString("N");

        public async ValueTask DisposeAsync()
        {
            foreach (var log in _logs)
                await log.DisposeAsync();
        }

        public Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            BallotAsync(true, nodeId, header, lastLogIndex, lastLogTerm, cancellationToken);

        public Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            BallotAsync(false, nodeId, header, lastLogIndex, lastLogTerm, cancellationToken);

        public async Task<bool> PromoteAsync(string groupId, ulong term, CancellationToken cancellationToken)
        {
            Term = term;
            var noop = new ReplicaLogRecord(Index + 1, term, ReplicaLeaderOperationId.Create(term, Index + 1),
                ReplicaLeaderOperationId.OperationScope, ReplicaLeaderOperationId.Fingerprint(groupId, term),
                GroupRecordKinds.LeaderTerm, string.Empty, default, ReplicaLeaderOperationId.MutationKind, default,
                ReplicaOutcomeCodec.NotApplied, 0, DateTime.UnixEpoch.Ticks, 0);
            await CommitAsync(ReplicaLogCodec.Encode(in noop), cancellationToken);
            return true;
        }

        public Task<bool> RetireAsync(string groupId, CancellationToken cancellationToken) => Task.FromResult(true);

        public Task HeartbeatAsync(string groupId, CancellationToken cancellationToken) => Task.CompletedTask;

        public ReplicaApplyProgress ApplyProgress(string groupId) => default;

        public ReplicaAppendProgress AppendProgress(string groupId) => default;

        internal async Task StartAsync(CancellationToken token)
        {
            foreach (var log in _logs)
                await log.OpenSeededAsync(token);

            var voting = new ReplicaVotingConfiguration(3, 7, 7);
            await CommitAsync(ReplicaVotingRecordCodec.Encode(new ReplicaVotingRecord(1, 1, [.. Members], in voting)), token);
            await ElectAsync(token);
            // The test starts with a validated four-group checkpoint at index 10.
            if (_id == Metadata)
            {
                while (Index < 10)
                    _ = await PromoteAsync(Key, Term, token);
            }
        }

        internal async Task<CatalogCheckpoint> DecideAsync(CatalogCheckpoint state, RangeCatalogCommand command, CancellationToken token)
        {
            if (_id != Metadata || !Authorized)
                throw new InvalidOperationException("No catalog authority.");
            var entry = new CatalogLogCommand(CatalogLogCommand.RangeVersion, Cluster, Index + 1, Term,
                CatalogOperation.Range, null, null, null, Range: command);
            await CommitAsync(CatalogLogCodec.Encode(entry), token);
            var updated = RangeDecisionLedger.Apply(state, command, Index, Term);
            if (updated.Revision == Index && command.Action == RangeCatalogAction.Policy)
            {
                var previous = state.Ranges!;
                var policy = command.Policy!.Value with { Revision = Index };
                var expected = previous with { Metadata = previous.Metadata with { Policy = policy } };
                _ = await Assert.That(updated).IsEqualTo(state with { Revision = Index, Ranges = expected });
                _projection?.PolicyApplied(updated.Ranges!.Metadata.Policy, Term);
            }
            else if (updated.Revision == Index)
                _projection?.CatalogApplied(updated, Term);
            return updated;
        }

        internal async Task<CatalogCheckpoint> RecoverCatalogAsync(CancellationToken token)
        {
            var state = Create();
            for (ulong i = state.Revision + 1; i <= Index; i++)
            {
                var batch = await _logs[_leader].ReadEntriesAsync(i, 1, token);
                var entry = batch.Entries[0];
                if (entry.LogIndex != i || batch.CommitIndex < i)
                    throw new InvalidDataException("Replacement has a gap in its catalog prefix.");
                if (!ReplicaEntryPolicy.IsLeaderNoop(in entry))
                    state = RangeDecisionLedger.Apply(state, CatalogLogCodec.Decode(in entry).Range!, entry.LogIndex, entry.Term);
            }

            return state;
        }

        internal async Task IsolateAsync(CancellationToken token)
        {
            _isolated = true;
            _clock.Advance(Options.ElectionTimeout);
            _ = await Assert.That((await _driver.StepAsync(token)).Event).IsEqualTo(ElectionEvent.SteppedDown);
            _clock.Advance(Options.ElectionTimeout);
            _ = await Assert.That((await _driver.StepAsync(token)).Event).IsEqualTo(ElectionEvent.PreVoteLost);
            _projection?.Isolated(_id);
        }

        internal async Task ReplaceAsync(CancellationToken token)
        {
            _leader = 1;
            _isolated = false;
            var status = await _logs[_leader].GetStatusAsync(token);
            _ = await Assert.That(status.CommitIndex).IsEqualTo(Index);
            var baseline = _id == Metadata ? null : await ((IFollowerLog)_logs[_leader]).ReadRangeImageAsync(token);
            _replay = baseline?.Restore() ?? new RangeTransferReplay(Cluster, _id, 1);
            for (ulong i = (baseline?.Applied.Index ?? 0) + 1; i <= status.CommitIndex; i++)
            {
                var batch = await _logs[_leader].ReadEntriesAsync(i, 1, token);
                var entry = batch.Entries[0];
                if (entry.LogIndex != i || batch.CommitIndex < i)
                    throw new InvalidDataException("Replacement has a gap in its committed prefix.");
                if (ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan))
                    _replay.Append(entry.PayloadSpan, new(i, entry.Term));
            }

            await ElectAsync(token);
            _projection?.Recovered(_id, Term, Index, Authorized);
        }

        internal RangeTransferRecord? Read(RangeTransferIdentity id) => Authorized
            ? _replay.Latest(id.Attempt)
            : throw new InvalidOperationException("No election authority.");

        internal async Task AppendAsync(RangeTransferRecord record, CancellationToken token)
        {
            if (!Authorized || record.Position != new HandoffLogPosition(Index + 1, Term))
                throw new InvalidOperationException("Stale append.");

            byte[] encoded = record.Encode();
            await CommitAsync(encoded, token);
            _replay.Append(encoded, record.Position);
            _projection?.Applied(_replay.Latest(record.Identity.Attempt)!, _replay.Pins(record.Position.Index));
        }

        private async Task ElectAsync(CancellationToken token)
        {
            _state = new ReplicaGroupState(3, Options, _clock);
            _state.ApplyBlock.Assess();
            _driver = new ReplicaGroupElection(_state, _logs[_leader], this, this, Members,
                new ReplicaRpcHeader(Key, new byte[] { 9, 8, 7 }, 1, 0, string.Empty, Members[_leader]));
            _ = await _driver.StepAsync(token);
            _clock.Advance(Options.ElectionTimeout);
            _ = await Assert.That((await _driver.StepAsync(token)).Event).IsEqualTo(ElectionEvent.Authorized);
            _ = await Assert.That((await _logs[_leader].GetStatusAsync(token)).VotedFor).IsEqualTo(Members[_leader]);
        }

        private Task<FollowerLogVoteResult> BallotAsync(bool preVote, string node, ReplicaRpcHeader header, ulong index, ulong term, CancellationToken token)
        {
            if (_isolated || node != Members[_leader + 1])
                return Task.FromResult(new FollowerLogVoteResult(false, "unreachable", 0));
            var request = new ElectionVoteRequest(header.SenderNodeId, header.Term, index, term);
            var log = _logs[_leader + 1];
            return preVote ? log.CheckPreVoteAsync(request, token) : log.RequestVoteAsync(request, token);
        }

        internal async Task AppendCompetingAsync(RangeCatalogCommand first, RangeCatalogCommand second, CancellationToken token)
        {
            if (_id != Metadata || !Authorized)
                throw new InvalidOperationException("No catalog authority.");
            await CommitBatchAsync([Frame(first, Index + 1), Frame(second, Index + 2)], token);
            if (_projection != null)
                _projection.CatalogApplied(await RecoverCatalogAsync(token), Term);

            FollowerLogEntry Frame(RangeCatalogCommand command, ulong index) => new(index, Term, CatalogLogCodec.Encode(
                new CatalogLogCommand(CatalogLogCommand.RangeVersion, Cluster, index, Term, CatalogOperation.Range, null, null, null, Range: command)));
        }

        private Task CommitAsync(byte[] payload, CancellationToken token) =>
            CommitBatchAsync([new FollowerLogEntry(Index + 1, Term, payload)], token);

        private async Task CommitBatchAsync(FollowerLogEntry[] entries, CancellationToken token)
        {
            var entry = entries[^1];
            var request = new FollowerLogAppendRequest(Members[_leader], Term, Index, _lastTerm, Index, entries);
            for (int i = _leader; i < _logs.Length; i++)
            {
                var result = await _logs[i].AppendAsync(request, token);
                if (!result.Success)
                    throw new InvalidDataException($"Append refused: {result.RefusalCode}.");
            }

            // All three logs before isolation, the surviving majority afterwards.
            for (int i = _leader; i < _logs.Length; i++)
            {
                if (!(await _logs[i].AdvanceCommitAsync(entry.LogIndex, token)).Success ||
                    !(await _logs[i].AdvanceAppliedAsync(entry.LogIndex, token)).Success)
                    throw new InvalidDataException("Failed to persist the committed prefix.");
            }

            Index = entry.LogIndex;
            _lastTerm = Term;
        }
    }
}
