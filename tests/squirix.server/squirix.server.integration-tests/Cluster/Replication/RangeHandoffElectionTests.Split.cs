using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Core;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
    /// <summary>RF3 preserves the split barrier, receipts and both keys across a real election and snapshot restore.</summary>
    /// <param name="cut">Zero aborts before fencing, one aborts after fencing, two and three commit across an election.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    [Arguments(3)]
    public async Task SplitAcrossOwnerElection(int cut, CancellationToken token)
    {
        using var root = new TempDirectory("split-range");
        using var disk = new TempDirectory("split-owner");
        await using var source = new Group(root, A);
        await source.OpenRecoveryGroupAsync(Left, disk, token);
        await new SplitScenario(root, source, cut, token).RunAsync();
    }

    private sealed partial class Group
    {
        internal async Task<RangeServingPrefix> ApplySplitAsync(RangeGeometryRecord item, RangeParticipant actor, CancellationToken token)
        {
            if (!Authorized || item.Group != GroupId || item.Position != new HandoffLogPosition(Index + 1, Term))
                throw new InvalidDataException("Stale split owner.");
            var entry = new FollowerLogEntry(Index + 1, Term, item.Encode());
            var request = new FollowerLogAppendRequest(Members[Leader], Term, Index, LastTerm, Index, new[] { entry });
            for (var i = Leader; i < Logs.Length; i++)
            {
                if (!(await Logs[i].AppendAsync(request, token)).Success)
                    throw new InvalidDataException("Split replication refused.");
            }

            for (var i = Leader; i < Logs.Length; i++)
            {
                if (!(await Logs[i].AdvanceCommitAsync(entry.LogIndex, token)).Success)
                    throw new InvalidDataException("Split commit refused.");
            }

            Index = entry.LogIndex;
            LastTerm = Term;
            var batch = await LeaderLog.ReadEntriesAsync(Index, 1, token);
            if (batch.CommitIndex != Index || batch.Entries.Count != 1)
                throw new InvalidDataException("Missing committed split.");
            var applied = RangeParticipant.Geometry.ApplyGeometry(actor, RangeGeometryRecord.Decode(batch.Entries[0].PayloadSpan));
            return (await LeaderLog.AdvanceAppliedAsync(Index, token)).Success ? applied : throw new InvalidDataException("Split application refused.");
        }
    }

    private sealed class SplitScenario
    {
        private const string FirstKey = "x{a}";
        private const string SecondKey = "abc";
        private readonly RecoveryCache _cache;
        private readonly RangeChange _change;
        private readonly int _cut;
        private readonly List<RangeGeometryEvent> _events;
        private readonly RangeRoute _lower;
        private readonly string _root;
        private readonly Group _source;
        private readonly CancellationToken _token;
        private readonly RangeRoute _upper;
        private CatalogCheckpoint _catalog;
        private RangeServingPrefix? _current;
        private RangeParticipant _participant;
        private GeometryPlan _plan;

        internal SplitScenario(string root, Group source, int cut, CancellationToken token)
        {
            _root = root;
            _source = source;
            _cut = cut;
            _token = token;
            _catalog = Fixture.Create();
            _cache = new RecoveryCache(-1);
            _participant = Owner();
            _events = [];
            _lower = Left with { Id = Fixture.Id(101), Epoch = 2, End = 1UL << 62 };
            _upper = Left with { Id = Fixture.Id(102), Epoch = 2, Start = 1UL << 62 };
            _change = new RangeChange(Fixture.Id(103), Fixture.Id(104), 1, 1, [Left], [_lower, _upper]);
            _plan = new GeometryPlan(_change.Attempt, GeometryAction.Split, Span(Left), null, Span(_lower), Span(_upper), 1, 1);
        }

        private RangeServingPrefix Prefix => _current ?? ThrowHelper.Throw<RangeServingPrefix>(new InvalidDataException("Missing restored split prefix."));

        internal async Task RunAsync()
        {
            await _source.WriteRecoveryValueAsync(FirstKey, _cache, _token);
            await _source.WriteRecoveryValueAsync(SecondKey, _cache, _token);
            _current = await RestoreAsync();
            Recovered(_source, Prefix);
            CheckCoverage(true);
            Decide(new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Revision, _change), GeometryStep.Reserve);
            var reservation = _catalog.Revision;
            var fence = new RangeGeometryRecord(Cluster, _change, reservation, RangeGeometryStep.Fence, Next(), Next());
            HandoffLogPosition barrier = default;
            if (_cut > 0)
            {
                await ApplyAsync(fence, GeometryStep.Fence);
                barrier = fence.Position;
                await CheckPinnedAsync();
            }

            if (_cut != 3)
                await ReplaceAsync();
            HandoffLogPosition decision;
            RangeGeometryRecord terminal;
            if (_cut < 2)
            {
                Decide(new RangeCatalogCommand(RangeCatalogAction.Abort, _catalog.Revision, _change), GeometryStep.Abort);
                decision = new HandoffLogPosition(_catalog.Revision, 1);
                terminal = new RangeGeometryRecord(Cluster, _change, reservation, RangeGeometryStep.Abort, Next(), barrier, decision);
                await ApplyAsync(terminal, GeometryStep.Unfreeze);
            }
            else
            {
                Decide(new RangeCatalogCommand(RangeCatalogAction.Commit, _catalog.Revision, _change, barrier, Digest: fence.FenceDigest()), GeometryStep.Decide);
                decision = new HandoffLogPosition(_catalog.Revision, 1);
                var apply = new RangeGeometryRecord(Cluster, _change, reservation, RangeGeometryStep.Apply, Next(), barrier, decision);
                _ = await Assert.That(RangeParticipant.Geometry.AuthorizesGeometry(_participant, apply with { Barrier = barrier with { Term = barrier.Term + 1 } })).IsFalse();
                await ApplyAsync(apply, GeometryStep.Activate);
                await CheckPinnedAsync();
                if (_cut == 3)
                    await ReplaceAsync();
                Decide(new RangeCatalogCommand(RangeCatalogAction.Publish, _catalog.Revision, _change, Decision: decision.Index, Applied: apply.Position), null);
                terminal = new RangeGeometryRecord(
                    Cluster,
                    _change,
                    reservation,
                    RangeGeometryStep.Release,
                    Next(),
                    barrier,
                    decision,
                    new HandoffLogPosition(_catalog.Revision, 1));
                await ApplyAsync(terminal, GeometryStep.Release);
            }

            Decide(new RangeCatalogCommand(RangeCatalogAction.Release, _catalog.Revision, _change, Decision: decision.Index, Cleanup: terminal.Position), GeometryStep.Finish);
            await VerifyRestoredAsync(fence, terminal);
        }

        private static GeometrySpan Span(RangeRoute route) => new(route.Id, route.Start, route.End, route.Owner, route.Epoch);

        private async Task<RangeTransferRecord> AppendAsync(Guid attempt, Group group, RangeParticipant actor, RangeTransferRecord command, GeometryStep? step)
        {
            var position = new HandoffLogPosition(group.Index + 1, group.Term);
            var record = command with
            {
                Position = position,
                Freeze = command.Step == RangeTransferStep.Freeze ? position : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? position : command.Seal,
            };
            _ = await Assert.That(actor.Authorizes(record)).IsTrue();
            await group.CommitRecoveryIntentAsync(record, _token);
            var state = await actor.ApplyAsync(record, _token);
            _ = await Assert.That((await group.LeaderLog.AdvanceAppliedAsync(position.Index, _token)).Success).IsTrue();
            if (record.Group == A)
                _current = state;
            if (step != null)
            {
                _events.Add(
                    new RangeGeometryEvent(
                        _events.Count + 1,
                        step.Value,
                        record.Group,
                        1,
                        _plan,
                        Term: position.Term,
                        Applied: position.Index,
                        Recoverable: step is GeometryStep.Seal or GeometryStep.Activate));
            }

            return state.ForkReplay().Latest(attempt)!;
        }

        private async Task ApplyAsync(RangeGeometryRecord item, GeometryStep step)
        {
            _ = await Assert.That(RangeParticipant.Geometry.AuthorizesGeometry(_participant, item)).IsTrue();
            _current = await _source.ApplySplitAsync(item, _participant, _token);
            _events.Add(
                new RangeGeometryEvent(
                    _events.Count + 1,
                    step,
                    A,
                    1,
                    _plan,
                    Term: Prefix.Image.Applied.Term,
                    Applied: Prefix.Image.Applied.Index,
                    Recoverable: step == GeometryStep.Activate));
        }

        private void CheckCoverage(bool expected)
        {
            if (Prefix.Covers(Cluster, _source.Index, 1, _source.Term, "cache", FirstKey) != expected ||
                Prefix.Covers(Cluster, _source.Index, 1, _source.Term, "cache", SecondKey) != expected)
                throw new InvalidDataException("Split exposed an incomplete or fenced interval.");
        }

        private async Task CheckPinnedAsync()
        {
            CheckCoverage(false);

            // The replacement needs both halves physically, without authority to serve either.
            _source.LeaderLog.BindRangeCapture(Cluster, _participant.CaptureForTransfer);
            _ = await Assert.That(await _source.LeaderLog.CompactThroughAsync(_source.Index, _token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            var capture = await _source.LeaderLog.CaptureSnapshotAsync(_token);
            _ = await Assert.That(capture.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.Captured);
            var install = await Assert.That(Owner().ValidateInstall(capture.Snapshot)).IsNotNull();
            var restored = new RangeServingPrefix(RangeGroupImage.ReadBaseline(capture.Snapshot.RangeImage));
            foreach (var name in new[] { FirstKey, SecondKey })
            {
                var key = new CacheKey("cache", name);
                _ = await Assert.That(install.Covers(key, _cache.Values[key].ReplicaOrigin)).IsTrue();
                _ = await Assert.That(restored.Covers(Cluster, _source.Index, 1, _source.Term, "cache", name)).IsFalse();
            }

            _ = await Assert.That(restored.CanReconfigure(_source.Index, 1)).IsFalse();
        }

        private void Decide(RangeCatalogCommand command, GeometryStep? step)
        {
            var next = RangeDecisionLedger.Apply(_catalog, command, _catalog.Revision + 1, 1);
            if (next.Revision != _catalog.Revision + 1)
                throw new InvalidDataException($"Catalog declined {command.Action}.");
            _catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
            if (step != null)
                _events.Add(new RangeGeometryEvent(_events.Count + 1, step.Value, RangeGeometryTrace.Catalog, 1, _plan, Term: 1, Applied: _catalog.Revision));
        }

        private async Task MoveLowerAsync()
        {
            using var targetDisk = new TempDirectory("split-child");
            await using var target = new Group(_root, C);
            await target.OpenRecoveryGroupAsync(Right, targetDisk, _token);
            var destination = new RecoveryCache(-1);
            var recipient = new RangeParticipant(Cluster, C, () => _catalog, destination.Payload, static (_, _) => Task.CompletedTask);
            var initial = await recipient.RestoreAsync(target.LeaderLog, target.Index, _token);
            Recovered(target, initial!);
            var move = Fixture.Move(110, _lower, C);
            _plan = new GeometryPlan(move.Attempt, GeometryAction.Move, Span(_lower), null, Span(move.Successors[0]), null, 1, 1);
            var identity = RangeHandoffProof.Identity(Cluster, move);
            Decide(new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Revision, move), GeometryStep.Reserve);
            var freeze = await AppendAsync(identity.Attempt, _source, _participant, RangeHandoffProgress.ParticipantStep(_catalog, identity, null, null), GeometryStep.Fence);
            _ = await Assert.That(Prefix.Covers(Cluster, _source.Index, 1, _source.Term, "cache", FirstKey)).IsFalse();
            _ = await Assert.That(Prefix.Covers(Cluster, _source.Index, 1, _source.Term, "cache", SecondKey)).IsTrue();
            Serve(_source, _upper);
            await using var export = await _participant.ExportAsync(freeze, _token);
            var manifest = await RangeTransferChunks.SendAsync(
                freeze,
                export,
                export.Length,
                async (sequence, data, digest, ct) =>
                {
                    _ = ct;
                    var chunk = new RangeTransferRecord(identity, default, RangeTransferStep.Chunk, freeze.Position, sequence, digest, data);
                    _ = await AppendAsync(identity.Attempt, target, recipient, chunk, null);
                },
                _token);
            var sealRecord = new RangeTransferRecord(identity, default, RangeTransferStep.Seal, freeze.Position, manifest.Count, manifest.Digest);
            var seal = await AppendAsync(identity.Attempt, target, recipient, sealRecord, GeometryStep.Seal);
            Decide(RangeHandoffProgress.CatalogStep(_catalog, identity, freeze, seal, manifest), GeometryStep.Decide);
            var activate = await AppendAsync(identity.Attempt, target, recipient, RangeHandoffProgress.ParticipantStep(_catalog, identity, freeze, seal), GeometryStep.Activate);
            Decide(RangeHandoffProgress.CatalogStep(_catalog, identity, freeze, activate, null), GeometryStep.Publish);
            var publish = await AppendAsync(identity.Attempt, target, recipient, RangeHandoffProgress.ParticipantStep(_catalog, identity, freeze, activate), null);
            var retire = await AppendAsync(
                identity.Attempt,
                _source,
                _participant,
                RangeHandoffProgress.ParticipantStep(_catalog, identity, freeze, publish),
                GeometryStep.Release);
            Decide(RangeHandoffProgress.CatalogStep(_catalog, identity, retire, publish, null), GeometryStep.Finish);
            Serve(_source, _upper);
            _ = await Assert.That(Prefix.Covers(Cluster, _source.Index, 1, _source.Term, "cache", SecondKey)).IsTrue();
            _ = await Assert.That(Prefix.Covers(Cluster, _source.Index, 1, _source.Term, "cache", FirstKey)).IsFalse();
            _ = await Assert.That(_cache.Values.Count).IsEqualTo(1);
            _ = await Assert.That(_cache.Values.ContainsKey(new CacheKey("cache", SecondKey))).IsTrue();
            _ = await Assert.That(destination.Values.Count).IsEqualTo(1);
            _ = await Assert.That(destination.Values.ContainsKey(new CacheKey("cache", FirstKey))).IsTrue();
            _ = await Assert.That(_catalog.Ranges!.Routes[0]).IsEqualTo(move.Successors[0]);
            _ = await Assert.That(_catalog.Ranges.Routes[1]).IsEqualTo(_upper);
        }

        private HandoffLogPosition Next() => new(_source.Index + 1, _source.Term);

        private RangeParticipant Owner() => new(Cluster, A, () => _catalog, _cache.Payload, static (_, _) => Task.CompletedTask);

        private void Recovered(Group group, RangeServingPrefix state)
        {
            _events.Add(new RangeGeometryEvent(_events.Count + 1, GeometryStep.Crash, state.Image.Group, 1));
            _events.Add(
                new RangeGeometryEvent(
                    _events.Count + 1,
                    GeometryStep.Recover,
                    state.Image.Group,
                    1,
                    Term: group.Term,
                    Applied: group.Index,
                    Recoverable: group.Authorized && state.Image.Applied == new HandoffLogPosition(group.Index, group.Term)));
        }

        private async Task ReplaceAsync()
        {
            var term = _source.Term;
            await _source.IsolateAsync(_token);
            var candidate = await Owner().RestoreAsync(_source.RecoveryCandidate, _source.Index, _token);
            _ = await Assert.That(candidate!.Image.Applied).IsEqualTo(Prefix.Image.Applied);
            _ = await Assert.That(candidate.ForkReplay().Geometry(_change.Attempt)?.Step).IsEqualTo(Prefix.ForkReplay().Geometry(_change.Attempt)?.Step);
            _ = await Assert.That((await _source.RecoveryCandidate.AdvanceAppliedAsync(_source.Index, _token)).Success).IsTrue();
            await _source.ReplaceAsync(_token);
            _ = await Assert.That(_source.Term).IsGreaterThan(term);
            _participant = Owner();
            _current = await RestoreAsync();
            Recovered(_source, Prefix);
            CheckCoverage(_cut == 0);
            _ = await Assert.That(Prefix.Image.Receipts.Length).IsEqualTo(2);
            if (_cut > 0)
                await CheckPinnedAsync();
        }

        private async Task<RangeServingPrefix> RestoreAsync() => await _participant.RestoreAsync(_source.LeaderLog, _source.Index, _token) ??
                                                                 ThrowHelper.Throw<RangeServingPrefix>(new InvalidDataException("Missing split owner."));

        private void Serve(Group group, RangeRoute route) => _events.Add(
            new RangeGeometryEvent(_events.Count + 1, GeometryStep.Serve, route.Owner, 1, Authority: Span(route), Term: group.Term, Applied: group.Index));

        private async Task VerifyRestoredAsync(RangeGeometryRecord fence, RangeGeometryRecord terminal)
        {
            CheckCoverage(true);
            _ = await Assert.That(RangeParticipant.Geometry.AuthorizesGeometry(_participant, fence with { Position = Next(), Barrier = Next() })).IsFalse();
            var log = _source.LeaderLog;
            log.BindRangeCapture(Cluster, _participant.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(_source.Index, _token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            var image = await log.ReadRangeImageAsync(_token);
            _ = await Assert.That(image!.Applied).IsEqualTo(terminal.Position);
            _participant = Owner();
            _current = await RestoreAsync();
            CheckCoverage(true);
            _ = await Assert.That(Prefix.Image.Receipts.Length).IsEqualTo(2);
            _ = await Assert.That(Prefix.ForkReplay().Geometry(_change.Attempt)?.Step).IsEqualTo(terminal.Step);
            if (_cut < 2)
            {
                _ = await Assert.That(Prefix.Image.Owned.AsSpan().SequenceEqual(_change.Parents.AsSpan())).IsTrue();
                Serve(_source, Left);
            }
            else
            {
                _ = await Assert.That(Prefix.Image.Owned.AsSpan().SequenceEqual(_change.Successors.AsSpan())).IsTrue();
                Serve(_source, _lower);
                Serve(_source, _upper);
                if (_cut == 3)
                    await MoveLowerAsync();
            }

            GeometrySpan[] initial = [Span(Left), Span(Right)];
            _ = await Assert.That(RangeGeometryTrace.Replay(initial, _events, _events.Count, true)).IsTrue();
            var at = _events.FindIndex(static item => item.Step == GeometryStep.Finish);
            _events[at] = _events[at] with { Plan = _events[at].Plan! with { Parent = Span(_lower) } };
            _ = await Assert.That(RangeGeometryTrace.Replay(initial, _events, _events.Count, true)).IsFalse();
        }
    }
}
