using System;
using System.Collections.Frozen;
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
using Squirix.Server.TestKit;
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
    private static readonly Guid Cluster = Fixture.Id(1);
    private static readonly Guid Metadata = Fixture.Id(90);
    private static readonly Guid A = Fixture.Id(2);
    private static readonly Guid B = Fixture.Id(3);
    private static readonly Guid C = Fixture.Id(4);
    private static readonly Guid D = Fixture.Id(5);
    private static readonly RangeRoute Left = new(Fixture.Id(6), 0, 1UL << 63, A, 1);
    private static readonly RangeRoute Right = new(Fixture.Id(7), 1UL << 63, RangeBoundaryCodec.EndOfSpace, C, 1);
    private static readonly RangeChange First = Fixture.Move(10, Left, B);
    private static readonly RangeChange Back = Fixture.Move(20, First.Successors[0], A);
    private static readonly RangeChange Independent = Fixture.Move(30, Right, D);

    /// <summary>A replacement resumes the committed chunk while a disjoint move can complete without that leader.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public Task ReplacesTargetDuringConcurrentMoves(CancellationToken token) =>
        ConcurrentMoves.ExerciseAsync(false, false, token);

    /// <summary>Two live reservations involve the same failing voter group in opposite roles or as both targets.</summary>
    /// <param name="reverse">Move A to B while moving B to A, or move C to A while moving B to A.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public Task ReplacesSharedLeaderDuringMoves(bool reverse, CancellationToken token) =>
        ConcurrentMoves.ExerciseAsync(true, reverse, token);

    /// <summary>Checks that a paused catalog drains pending work after an election.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public Task PausedCatalogDrainsAfterElection(CancellationToken token) =>
        ConcurrentMoves.ExerciseAsync(false, false, token, true);

    private static class Fixture
    {
        internal static void BindCheckpoint(IFollowerLog log, RangeGroupImage checkpoint) => log.BindRangeCapture(Cluster, _ => checkpoint.Pack());

        internal static Guid Id(int value) => new(value, 0, 0, new byte[8]);

        internal static RangeChange Move(int id, RangeRoute parent, Guid target) => new(
            Id(id),
            Id(id + 1),
            1,
            1,
            [parent],
            [parent with { Id = Id(id + 2), Owner = target, Epoch = parent.Epoch + 1 }]);

        internal static CatalogCheckpoint Create()
        {
            var manifest = new GenesisManifest(1, Cluster, [Node("a"), Node("b"), Node("c")]);
            var membership = new CatalogMembership(Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
            var groups = new CatalogGroupDirectory([Placement(A, 2), Placement(B, 4), Placement(C, 6), Placement(D, 8)], membership, 10);
            var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 2), [], [], []);
            return new CatalogCheckpoint(Cluster, 10, membership) { Groups = groups, Ranges = new RangeCatalogState(10, [Left, Right], metadata) };
        }

        internal static CatalogGroupPlacement Placement(Guid group, int index) =>
            new(
                new CatalogGroupPlan(Id(40 + index), group, "a", ["a", "b", "c"]),
                Convert.ToUInt64(index),
                new CatalogGroupProof(group, Id(40 + index), 2, 2, 1),
                Convert.ToUInt64(index) + 1);

        internal static CatalogNodeIdentity Node(string name) =>
            new(name, Id(name[0]), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
    }

    private sealed class ConcurrentMoves
    {
        private readonly Group _control;
        private readonly Group _a;
        private readonly FrozenDictionary<Guid, Group> _groups;
        private readonly CancellationToken _token;
        private readonly FakeTimeProvider _clock;
        private readonly RangeBatchScheduler _scheduler;
        private readonly ElectionProjection _projection;
        private readonly TaskCompletionSource _received;
        private readonly TaskCompletionSource _lost;
        private readonly RangeHandoffDriver _driver;
        private CatalogCheckpoint _catalog;

        internal ConcurrentMoves(Group control, Group a, Dictionary<Guid, Group> groups, CancellationToken token)
        {
            _control = control;
            _a = a;
            _groups = groups.ToFrozenDictionary();
            _token = token;
            _clock = new FakeTimeProvider();
            _scheduler = new RangeBatchScheduler(_clock, 2);
            _catalog = Fixture.Create();
            _projection = new ElectionProjection(_catalog, _control, _a, _groups[B], _groups[C], _groups[D]);
            _received = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _lost = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var peers = new RangeHandoffDriver.Peers(
                (group, id, _) => Task.FromResult(_groups[group].Read(id)),
                AppendAsync,
                (command, _) => ApplyAsync(command.Range!),
                static (_, _) => Task.FromResult<Stream>(new MemoryStream(new byte[HandoffFields.ImageChunkBytes + 1], false)));
            _driver = new RangeHandoffDriver(_scheduler, "a", peers);
        }

        internal static async Task ExerciseAsync(bool shared, bool reverse, CancellationToken token, bool pause = false)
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

            await new ConcurrentMoves(control, a, groups, token).RunAsync(shared, reverse, pause);
        }

        private async Task RunAsync(bool shared, bool reverse, bool pause)
        {
            _ = await ReserveAsync(First);
            await DrainAsync(First);
            _ = await Assert.That(_catalog.Ranges!.Routes[0]).IsEqualTo(First.Successors[0]);

            _clock.Advance(TimeSpan.FromSeconds(1));
            _scheduler.Observe(true, HandoffPressure.None);
            var other = shared ? Fixture.Move(30, Right, A) : Independent;
            if (reverse)
            {
                _ = await ReserveAsync(other);
                await DrainAsync(other);
                other = Fixture.Move(70, other.Successors[0], B);
            }

            // X03. With no competing claim, the only difference from the accepted move is the skipped cursor.
            var skipped = Back with { After = FirstBoundary() };
            var skip = new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Revision, skipped);
            var rejected = await _control.DecideAsync(_catalog, skip, _token);
            _ = await Assert.That(rejected.Revision).IsEqualTo(_catalog.Revision);
            _ = await Assert.That(RangeHandoffProof.Find(rejected, RangeHandoffProof.Identity(Cluster, skipped))).IsNull();
            _ = await ReserveAsync(Back);
            _ = await ReserveAsync(other);
            var stale = new RangeCatalogCommand(RangeCatalogAction.Abort, _catalog.Revision, Back);
            await AdvanceAsync(Back);
            var held = AdvanceAsync(Back);
            try
            {
                await CheckHeldAsync(shared, pause, other, held);
                await ReplaceLeadersAsync(shared, pause, other, held, stale, skipped);
            }
            finally
            {
                _lost.SetResult();
                try
                {
                    await held;
                    Assert.Fail("Expected the old target response to be lost.");
                }
                catch (IOException error)
                {
                    _ = await Assert.That(error).IsTypeOf<IOException>();
                }
            }

            await VerifyDrainedAsync(other, pause, reverse);
        }

        private async Task CheckHeldAsync(bool shared, bool pause, RangeChange other, Task held)
        {
            if (await Task.WhenAny(_received.Task, held).WaitAsync(_token) == held)
            {
                await held;
                throw new InvalidOperationException("The first chunk was not held.");
            }

            if (shared)
            {
                await AdvanceAsync(other);
                var heldSource = _groups[other.Parents[0].Owner].Read(RangeHandoffProof.Identity(Cluster, other));
                _ = await Assert.That(heldSource!.Step).IsEqualTo(RangeTransferStep.Freeze);
                _ = await Assert.That(held.IsCompleted).IsFalse();
            }

            if (pause)
            {
                var previous = _catalog.Ranges!.Metadata.Policy;
                _ = await ApplyAsync(new RangeCatalogCommand(RangeCatalogAction.Policy, _catalog.Revision, Policy: previous with { Paused = true, Concurrency = 1 }));
                _ = await Assert.That(_catalog.Ranges.Metadata.Policy.Paused).IsTrue();
                _ = await Assert.That(RangeHandoffWorker.Pending(_catalog).Count).IsEqualTo(2);

                // The held chunk occupies the only permit. Restore the second drain lane while
                // keeping new proposals paused, and require the independent move to finish.
                _ = await Assert.That(await _driver.AdvanceAsync(_catalog, RangeHandoffWorker.Pending(_catalog), _token)).IsFalse();
                var stopped = _catalog.Ranges.Metadata.Policy;
                _ = await ApplyAsync(new RangeCatalogCommand(RangeCatalogAction.Policy, _catalog.Revision, Policy: stopped with { Concurrency = 2 }));
                _ = await Assert.That(_catalog.Ranges.Metadata.Policy.Paused).IsTrue();
            }
        }

        private async Task ReplaceLeadersAsync(bool shared, bool pause, RangeChange other, Task held, RangeCatalogCommand stale, RangeChange skipped)
        {
            var oldTerm = _a.Term;
            await _a.IsolateAsync(_token);
            _ = await Assert.That(_a.Authorized).IsFalse();
            var frozen = RangeHandoffProof.Identity(Cluster, Back);
            _ = NodeExceptionAssert.For<InvalidOperationException>().Throws((Group: _a, Id: frozen), static pair => pair.Group.Read(pair.Id));
            if (shared)
                await _a.ReplaceAsync(_token);
            await DrainAsync(other);
            _ = await Assert.That(held.IsCompleted).IsFalse();
            await _control.IsolateAsync(_token);
            await _control.ReplaceAsync(_token);
            _catalog = await _control.RecoverCatalogAsync(_token);
            _ = await Assert.That(_catalog.Ranges!.Metadata.Policy.Paused).IsEqualTo(pause);
            var unchanged = await _control.DecideAsync(_catalog, stale, _token);
            _ = await Assert.That(unchanged.Revision).IsEqualTo(_catalog.Revision);
            var conflict = new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Revision, Fixture.Move(60, First.Successors[0], D));
            _ = await Assert.That((await _control.DecideAsync(_catalog, conflict, _token)).Revision).IsEqualTo(_catalog.Revision);
            _ = await Assert.That(RangeHandoffProof.Find(_catalog, RangeHandoffProof.Identity(Cluster, skipped))).IsNull();
            _ = await Assert.That(RangeHandoffWorker.Pending(_catalog).Count).IsEqualTo(1);
            _ = await Assert.That(_catalog.Ranges.Routes[0]).IsEqualTo(First.Successors[0]);
            _ = await Assert.That(_catalog.Ranges.Routes[1]).IsEqualTo(other.Successors[0]);
            if (!shared)
                await _a.ReplaceAsync(_token);
            _ = await Assert.That(_a.Term).IsGreaterThan(oldTerm);
            _ = await Assert.That(_a.Read(frozen)!.Sequence).IsEqualTo(1);
        }

        private async Task VerifyDrainedAsync(RangeChange other, bool pause, bool reverse)
        {
            await DrainAsync(Back);
            _ = await Assert.That(_catalog.Ranges!.Routes[0]).IsEqualTo(Back.Successors[0]);
            _ = await Assert.That(_catalog.Ranges.Routes[1]).IsEqualTo(other.Successors[0]);
            _ = await Assert.That(RangeHandoffWorker.Pending(_catalog).Count).IsEqualTo(0);
            var final = _a.Read(RangeHandoffProof.Identity(Cluster, Back))!;
            _ = await Assert.That(final.Step).IsEqualTo(RangeTransferStep.Publish);
            _ = await Assert.That(final.Sequence).IsEqualTo(2);
            _ = await Assert.That(final.Position.Term).IsEqualTo(_a.Term);
            if (pause)
            {
                var stopped = _catalog.Ranges.Metadata.Policy;
                _ = await Assert.That(stopped.Paused).IsTrue();
                _ = await ApplyAsync(new RangeCatalogCommand(RangeCatalogAction.Policy, _catalog.Revision, Policy: stopped with { Paused = false }));
                var replay = await _control.RecoverCatalogAsync(_token);
                _ = await Assert.That(replay.Ranges!.Metadata.Policy.Paused).IsFalse();
                _ = await Assert.That(replay.Ranges.Metadata.Policy.Revision).IsEqualTo(_catalog.Revision);
                _ = await Assert.That(RangeHandoffWorker.Pending(replay).Count).IsEqualTo(0);
            }

            var unpausedCount = reverse ? 40 : 32;
            await _projection.VerifyAsync(pause ? 35 : unpausedCount, true);
        }

        private async Task<CatalogCheckpoint> ApplyAsync(RangeCatalogCommand command)
        {
            var next = await _control.DecideAsync(_catalog, command, _token);
            if (next.Revision <= _catalog.Revision)
                throw new InvalidDataException("A catalog compare-and-set was refused.");
            _catalog.ValidateSuccessor(next);
            return _catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
        }

        private Task<CatalogCheckpoint> ReserveAsync(RangeChange change) => ApplyAsync(new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Revision, change));

        private async Task DrainAsync(RangeChange change)
        {
            for (var i = 0; i < 10; i++)
            {
                if (RangeHandoffProof.Find(_catalog, RangeHandoffProof.Identity(Cluster, change)) is { Released: > 0 })
                    return;
                await AdvanceAsync(change);
            }

            throw new InvalidDataException("Transfer did not release its reservation.");
        }

        private async Task AdvanceAsync(RangeChange change)
        {
            foreach (var work in RangeHandoffWorker.Pending(_catalog))
            {
                if (work.Identity.Attempt == change.Attempt && await _driver.AdvanceAsync(_catalog, [work], _token))
                    return;
            }

            throw new InvalidDataException("Expected progress on a reserved range.");
        }

        private async Task<RangeTransferRecord> AppendAsync(RangeTransferRecord command, bool precopy, CancellationToken cancellation)
        {
            _ = precopy;
            var group = _groups[command.Group];
            var position = new HandoffLogPosition(group.Index + 1, group.Term);
            var record = command with
            {
                Position = position,
                Freeze = command.Step == RangeTransferStep.Freeze ? position : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? position : command.Seal,
            };
            var decision = RangeHandoffProof.Find(_catalog, command.Identity)!;
            if (!RangeHandoffProof.Matches(decision, record, true))
                throw new InvalidDataException("Missing committed catalog evidence.");
            await group.AppendAsync(record, cancellation);
            if (record.Identity.Attempt == Back.Attempt && record is { Step: RangeTransferStep.Chunk, Sequence: 0 })
            {
                _received.SetResult();
                await _lost.Task.WaitAsync(cancellation);
                throw new IOException("The old target response was lost.");
            }

            return record;
        }
    }

    private abstract class ElectionGroup : IReplicaVoteGateway, IReplicaLeadership
    {
        private static readonly ElectionTimerOptions Options = new()
        {
            ElectionTimeout = TimeSpan.FromMilliseconds(500),
            HeartbeatInterval = TimeSpan.FromMilliseconds(100),
            MaxJitter = TimeSpan.Zero,
            VoteRpcTimeout = TimeSpan.FromMilliseconds(250),
            JitterSeed = 11UL,
        };

        private readonly FakeTimeProvider _clock = new();
        private ReplicaGroupState? _state;
        private ReplicaGroupElection? _driver;
        private bool _isolated;

        protected ElectionGroup(string root, Guid id)
        {
            GroupId = id;
            Replay = new RangeTransferReplay(Cluster, id, 1);
            for (var i = 0; i < Members.Length; i++)
                Logs[i] = OpenMember(root, i);
        }

        internal ulong Index { get; set; }

        internal ulong Term { get; private set; } = 1;

        internal bool Authorized => (_state ?? Utils.ThrowHelper.Throw<ReplicaGroupState>(new InvalidOperationException("Election not started."))).HasAuthority;

        protected static string[] Members { get; } = ["a", "b", "c"];

        protected Guid GroupId { get; }

        protected FollowerLog[] Logs { get; } = new FollowerLog[3];

        protected int Leader { get; private set; }

        protected ulong LastTerm { get; set; }

        protected RangeTransferReplay Replay { get; private set; }

        protected ElectionProjection? Projection { get; set; }

        protected string Key => GroupId == Metadata ? CatalogLogCommand.GroupId : GroupId.ToString("N");

        public Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            BallotAsync(true, nodeId, in header, lastLogIndex, lastLogTerm, cancellationToken);

        public Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            BallotAsync(false, nodeId, in header, lastLogIndex, lastLogTerm, cancellationToken);

        public async Task<bool> PromoteAsync(string groupId, ulong term, CancellationToken cancellationToken)
        {
            Term = term;
            var noop = new ReplicaLogRecord(
                Index + 1,
                term,
                ReplicaLeaderOperationId.Create(term, Index + 1),
                ReplicaLeaderOperationId.OperationScope,
                ReplicaLeaderOperationId.Fingerprint(groupId, term),
                GroupRecordKinds.LeaderTerm,
                string.Empty,
                default,
                ReplicaLeaderOperationId.MutationKind,
                default,
                ReplicaOutcomeCodec.NotApplied,
                0,
                DateTime.UnixEpoch.Ticks,
                0);
            await CommitAsync(ReplicaLogCodec.Encode(in noop), cancellationToken);
            return true;
        }

        public Task<bool> RetireAsync(string groupId, CancellationToken cancellationToken) => Task.FromResult(true);

        public Task HeartbeatAsync(string groupId, CancellationToken cancellationToken) => Task.CompletedTask;

        public ReplicaApplyProgress ApplyProgress(string groupId) => default;

        public ReplicaAppendProgress AppendProgress(string groupId) => default;

        internal async Task StartAsync(CancellationToken token)
        {
            foreach (var log in Logs)
                await log.OpenSeededAsync(token);

            var voting = new ReplicaVotingConfiguration(3, 7, 7);
            await CommitAsync(ReplicaVotingRecordCodec.Encode(new ReplicaVotingRecord(1, 1, [.. Members], in voting)), token);
            await ElectAsync(token);

            // The test starts with a validated four-group checkpoint at index 10.
            if (GroupId == Metadata)
            {
                while (Index < 10)
                    _ = await PromoteAsync(Key, Term, token);
            }
        }

        internal async Task IsolateAsync(CancellationToken token)
        {
            _isolated = true;
            var driver = _driver ?? Utils.ThrowHelper.Throw<ReplicaGroupElection>(new InvalidOperationException("Election not started."));
            _clock.Advance(Options.ElectionTimeout);
            _ = await Assert.That((await driver.StepAsync(token)).Event).IsEqualTo(ElectionEvent.SteppedDown);
            _clock.Advance(Options.ElectionTimeout);
            _ = await Assert.That((await driver.StepAsync(token)).Event).IsEqualTo(ElectionEvent.PreVoteLost);
            Projection?.Isolated(GroupId);
        }

        internal async Task ReplaceAsync(CancellationToken token)
        {
            Leader = 1;
            _isolated = false;
            var status = await Logs[Leader].GetStatusAsync(token);
            _ = await Assert.That(status.CommitIndex).IsEqualTo(Index);
            IFollowerLog elected = Logs[Leader];
            var baseline = GroupId == Metadata ? null : await elected.ReadRangeImageAsync(token);
            Replay = baseline?.Restore() ?? new RangeTransferReplay(Cluster, GroupId, 1);
            for (var i = (baseline?.Applied.Index ?? 0) + 1; i <= status.CommitIndex; i++)
            {
                var batch = await Logs[Leader].ReadEntriesAsync(i, 1, token);
                var entry = batch.Entries[0];
                if (entry.LogIndex != i || batch.CommitIndex < i)
                    throw new InvalidDataException("Replacement has a gap in its committed prefix.");
                if (ReplicaEntryPolicy.IsRangeTransfer(entry.PayloadSpan))
                    Replay.Append(entry.PayloadSpan, new HandoffLogPosition(i, entry.Term));
            }

            await ElectAsync(token);
            Projection?.Recovered(GroupId, Term, Index, Authorized);
        }

        protected FollowerLog OpenMember(string root, int index) =>
            new(
                Path.Join(root, Members[index]),
                Key,
                GroupComposition.Create(Key),
                NullLogger<FollowerLog>.Instance,
                new FollowerLogOptions
                {
                    LocalNodeId = Members[index],
                    TimeProvider = TimeProvider.System,
                    ShutdownTimeProvider = TimeProvider.System,
                },
                Cluster);

        protected async Task ElectAsync(CancellationToken token)
        {
            _state = new ReplicaGroupState(3, Options, _clock);
            _state.ApplyBlock.Assess();
            _driver = new ReplicaGroupElection(
                _state,
                Logs[Leader],
                this,
                this,
                Members,
                new ReplicaRpcHeader(Key, new byte[] { 9, 8, 7 }, 1, 0, string.Empty, Members[Leader]));
            _ = await _driver.StepAsync(token);
            _clock.Advance(Options.ElectionTimeout);
            _ = await Assert.That((await _driver.StepAsync(token)).Event).IsEqualTo(ElectionEvent.Authorized);
            _ = await Assert.That((await Logs[Leader].GetStatusAsync(token)).VotedFor).IsEqualTo(Members[Leader]);
        }

        protected Task CommitAsync(byte[] payload, CancellationToken token) =>
            CommitBatchAsync([new FollowerLogEntry(Index + 1, Term, payload)], token);

        protected async Task CommitBatchAsync(FollowerLogEntry[] entries, CancellationToken token)
        {
            var entry = entries[^1];
            var request = new FollowerLogAppendRequest(Members[Leader], Term, Index, LastTerm, Index, entries);
            for (var i = Leader; i < Logs.Length; i++)
            {
                var result = await Logs[i].AppendAsync(request, token);
                if (!result.Success)
                    throw new InvalidDataException($"Append refused: {result.RefusalCode}.");
            }

            // All three logs before isolation, the surviving majority afterwards.
            for (var i = Leader; i < Logs.Length; i++)
            {
                if (!(await Logs[i].AdvanceCommitAsync(entry.LogIndex, token)).Success ||
                    !(await Logs[i].AdvanceAppliedAsync(entry.LogIndex, token)).Success)
                    throw new InvalidDataException("Failed to persist the committed prefix.");
            }

            Index = entry.LogIndex;
            LastTerm = Term;
        }

        private Task<FollowerLogVoteResult> BallotAsync(bool preVote, string node, in ReplicaRpcHeader header, ulong index, ulong term, CancellationToken token)
        {
            if (_isolated || !string.Equals(node, Members[Leader + 1], StringComparison.Ordinal))
                return Task.FromResult(new FollowerLogVoteResult(false, "unreachable", 0));
            var request = new ElectionVoteRequest(header.SenderNodeId, header.Term, index, term);
            var log = Logs[Leader + 1];
            return preVote ? log.CheckPreVoteAsync(request, token) : log.RequestVoteAsync(request, token);
        }
    }

    private sealed partial class Group : ElectionGroup, IAsyncDisposable
    {
        internal Group(string root, Guid id)
            : base(root, id)
        {
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var log in Logs)
                await log.DisposeAsync();
        }

        internal async Task ReplaceAfterReopenAsync(string root, CancellationToken token)
        {
            await IsolateAsync(token);
            await Logs[1].DisposeAsync();
            Logs[1] = OpenMember(root, 1);
            await Logs[1].OpenAsync(token);
            await ReplaceAsync(token);
        }

        internal async Task<CatalogCheckpoint> DecideAsync(CatalogCheckpoint state, RangeCatalogCommand command, CancellationToken token)
        {
            if (GroupId != Metadata || !Authorized)
                throw new InvalidOperationException("No catalog authority.");
            var entry = new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                Cluster,
                Index + 1,
                Term,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: command);
            await CommitAsync(CatalogLogCodec.Encode(entry), token);
            var updated = RangeDecisionLedger.Apply(state, command, Index, Term);
            if (updated.Revision == Index && command.Action == RangeCatalogAction.Policy)
            {
                var previous = state.Ranges!;
                var policy = command.Policy!.Value with { Revision = Index };
                var expected = previous with { Metadata = previous.Metadata with { Policy = policy } };
                _ = await Assert.That(updated).IsEqualTo(state with { Revision = Index, Ranges = expected });
                Projection?.PolicyApplied(updated.Ranges!.Metadata.Policy, Term);
            }
            else if (updated.Revision == Index)
            {
                Projection?.CatalogApplied(updated, Term);
            }

            return updated;
        }

        internal async Task<CatalogCheckpoint> RecoverCatalogAsync(CancellationToken token)
        {
            var state = Fixture.Create();
            for (var i = state.Revision + 1; i <= Index; i++)
            {
                var batch = await Logs[Leader].ReadEntriesAsync(i, 1, token);
                var entry = batch.Entries[0];
                if (entry.LogIndex != i || batch.CommitIndex < i)
                    throw new InvalidDataException("Replacement has a gap in its catalog prefix.");
                if (!ReplicaEntryPolicy.IsLeaderNoop(in entry))
                    state = RangeDecisionLedger.Apply(state, CatalogLogCodec.Decode(in entry).Range!, entry.LogIndex, entry.Term);
            }

            return state;
        }

        internal RangeTransferRecord? Read(RangeTransferIdentity id) => Authorized
            ? Replay.Latest(id.Attempt)
            : throw new InvalidOperationException("No election authority.");

        internal async Task AppendAsync(RangeTransferRecord record, CancellationToken token)
        {
            if (!Authorized || record.Position != new HandoffLogPosition(Index + 1, Term))
                throw new InvalidOperationException("Stale append.");

            var encoded = record.Encode();
            await CommitAsync(encoded, token);
            Replay.Append(encoded, record.Position);
            Projection?.Applied(Replay.Latest(record.Identity.Attempt)!, Replay.Pins(record.Position.Index));
        }

        internal async Task AppendCompetingAsync(RangeCatalogCommand first, RangeCatalogCommand second, CancellationToken token)
        {
            if (GroupId != Metadata || !Authorized)
                throw new InvalidOperationException("No catalog authority.");
            await CommitBatchAsync([Frame(first, Index + 1), Frame(second, Index + 2)], token);
            Projection?.CatalogApplied(await RecoverCatalogAsync(token), Term);
            return;

            FollowerLogEntry Frame(RangeCatalogCommand command, ulong index)
            {
                return new FollowerLogEntry(index, Term, CatalogLogCodec.Encode(
                new CatalogLogCommand(CatalogLogCommand.RangeVersion, Cluster, index, Term, CatalogOperation.Range, null, null, null, Range: command)));
            }
        }
    }
}
