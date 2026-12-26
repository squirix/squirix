using System;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
    /// <summary>AR09–13, AR17. Move the left interval, then merge against the new map across a real RF3 election.</summary>
    /// <param name="abort">Abort after the barrier instead of committing the merge.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task MergePreservesRetryHistory(bool abort, CancellationToken token)
    {
        const long issued = 1_800_000_000_000;
        using var root = new TempDirectory("merge-groups");
        using var sourceDisk = new TempDirectory("merge-before");
        using var targetDisk = new TempDirectory("merge-after");
        await using var source = new Group(root, A);
        await using var owner = new Group(root, C);
        await source.OpenRecoveryGroupAsync(Left, sourceDisk, token);
        await owner.OpenRecoveryGroupAsync(Right, targetDisk, token);
        var leftFloor = new RangeRejectionFloor(Left.Start, Left.End, issued - 100);
        var rightFloor = new RangeRejectionFloor(Right.Start, Right.End, issued + 100);
        await source.SeedMergeFloorAsync(leftFloor, token);
        await owner.SeedMergeFloorAsync(rightFloor, token);
        await new MergeScenario(source, owner, abort, in leftFloor, in rightFloor, token).RunAsync();
    }

    private sealed class MergeScenario
    {
        private const long Issued = 1_800_000_000_000;
        private const string Deleted = "abc";
        private const string Expiring = "x{a}";
        private const string Resident = "a";
        private readonly Group _source;
        private readonly Group _owner;
        private readonly bool _abort;
        private readonly RangeRejectionFloor _leftFloor;
        private readonly RangeRejectionFloor _rightFloor;
        private readonly CancellationToken _token;
        private readonly RecoveryCache _original;
        private readonly RecoveryCache _local;
        private readonly List<RangeGeometryEvent> _events;
        private readonly RangeChange _move;
        private readonly RangeChange _stale;
        private CatalogCheckpoint _catalog;
        private GeometryPlan _plan;
        private RangeParticipant? _actor;
        private RangeServingPrefix? _current;

        internal MergeScenario(Group source, Group owner, bool abort, in RangeRejectionFloor leftFloor, in RangeRejectionFloor rightFloor, CancellationToken token)
        {
            _source = source;
            _owner = owner;
            _abort = abort;
            _leftFloor = leftFloor;
            _rightFloor = rightFloor;
            _token = token;
            _original = new RecoveryCache(-1);
            _local = new RecoveryCache(-1);
            _catalog = Fixture.Create();
            _events = [];
            _move = Fixture.Move(130, Left, C);
            var merged = new RangeRoute(Fixture.Id(133), Left.Start, Right.End, C, _move.Successors[0].Epoch + 1);
            _stale = new RangeChange(Fixture.Id(134), Fixture.Id(135), 1, 1, [Left, Right], [merged]);
            RejectReservation(_stale);
            _plan = new GeometryPlan(_move.Attempt, GeometryAction.Move, Span(Left), null, Span(_move.Successors[0]), null, 1, 1);
        }

        private static DateTime Deadline => DateTimeOffset.FromUnixTimeMilliseconds(Issued + 60_000).UtcDateTime;

        private RangeServingPrefix Prefix => _current ?? Utils.ThrowHelper.Throw<RangeServingPrefix>(new InvalidDataException("Missing restored merge prefix."));

        private RangeParticipant Actor => _actor ?? Utils.ThrowHelper.Throw<RangeParticipant>(new InvalidDataException("Missing merge participant."));

        internal async Task RunAsync()
        {
            var compare = await _source.ConditionalThenDeleteAsync(Deleted, _original, true, _token);
            await _source.WriteMergeEntryAsync(Left, Expiring, _original, Issued + 10, Deadline, _token);
            await _owner.WriteMergeEntryAsync(Right, Resident, _local, Issued + 200, null, _token);
            var sender = new RangeParticipant(Cluster, A, () => _catalog, _original.Payload, static (_, _) => Task.CompletedTask);
            _actor = Participant();
            Recovered(_source, (await sender.RestoreAsync(_source.LeaderLog, _source.Index, _token))!);
            _current = await RestoreOwnerAsync();
            Recovered(_owner, Prefix);
            var retirement = await ColocateAsync(sender);
            RejectReservation(_stale);
            var routes = _catalog.Ranges!.Routes;
            _ = await Assert.That(routes[0]).IsEqualTo(_move.Successors[0]);
            _ = await Assert.That(routes[1]).IsEqualTo(Right);
            var change = _stale with { Parents = [routes[0], routes[1]] };
            RejectReservation(change with { SourceConfiguration = 2 });
            RejectReservation(change with { Parents = [_move.Successors[0] with { Epoch = Left.Epoch }, Right] });
            _plan = new GeometryPlan(change.Attempt, GeometryAction.Merge, Span(routes[0]), Span(routes[1]), Span(_stale.Successors[0]), null, 1, 1);
            var grants = Prefix.Image.Grants;
            var oldDisk = new RangeInstall(RangeGroupImage.Unpack(Prefix.Image.Pack()), () => _catalog, _local.Payload);
            _ = await Assert.That(oldDisk.IsCurrent()).IsTrue();
            await CheckHistoryAsync(compare, grants);
            var priorOwnerPosition = Prefix.Image.Applied;
            Decide(new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Revision, change), GeometryStep.Reserve);
            var fence = new RangeGeometryRecord(Cluster, change, _catalog.Revision, RangeGeometryStep.Fence, Next(), Next());
            var (decision, terminal) = await ResolveAsync(change, retirement, priorOwnerPosition, fence);
            Decide(new RangeCatalogCommand(RangeCatalogAction.Release, _catalog.Revision, change, Decision: decision.Index, Cleanup: terminal.Position), GeometryStep.Finish);
            CheckServing(true);
            await VerifyRestoreAsync(oldDisk, compare, grants, change, terminal);
            await CheckCleanupAsync(sender, retirement, decision, terminal, change);
        }

        private static GeometrySpan Span(RangeRoute route) => new(route.Id, route.Start, route.End, route.Owner, route.Epoch);

        private async Task<(HandoffLogPosition Decision, RangeGeometryRecord Terminal)> ResolveAsync(
            RangeChange change,
            RangeTransferRecord retirement,
            HandoffLogPosition priorOwnerPosition,
            RangeGeometryRecord fence)
        {
            await ApplyAsync(fence, GeometryStep.Fence);
            CheckServing(false);
            var before = _owner.Term;
            await _owner.IsolateAsync(_token);
            var candidate = await Participant().RestoreAsync(_owner.RecoveryCandidate, _owner.Index, _token);
            _ = await Assert.That(candidate!.ForkReplay().Geometry(change.Attempt)?.Barrier).IsEqualTo(fence.Barrier);
            _ = await Assert.That((await _owner.RecoveryCandidate.AdvanceAppliedAsync(_owner.Index, _token)).Success).IsTrue();
            await _owner.ReplaceAsync(_token);
            _ = await Assert.That(_owner.Term).IsGreaterThan(before);
            _actor = Participant();
            _current = await RestoreOwnerAsync();
            Recovered(_owner, Prefix);
            CheckServing(false);
            _ = await Assert.That(Actor.Capture(_owner.Index).IsEmpty).IsTrue();
            HandoffLogPosition decision;
            RangeGeometryRecord terminal;
            if (_abort)
            {
                Decide(new RangeCatalogCommand(RangeCatalogAction.Abort, _catalog.Revision, change), GeometryStep.Abort);
                decision = new HandoffLogPosition(_catalog.Revision, 1);
                terminal = fence with { Step = RangeGeometryStep.Abort, Position = Next(), Decision = decision };
                await ApplyAsync(terminal, GeometryStep.Unfreeze);
            }
            else
            {
                Decide(new RangeCatalogCommand(RangeCatalogAction.Commit, _catalog.Revision, change, fence.Barrier, Digest: fence.FenceDigest()), GeometryStep.Decide);
                decision = new HandoffLogPosition(_catalog.Revision, 1);
                var apply = fence with { Step = RangeGeometryStep.Apply, Position = Next(), Decision = decision };
                await ApplyAsync(apply, GeometryStep.Activate);
                CheckServing(false);
                Decide(new RangeCatalogCommand(RangeCatalogAction.Publish, _catalog.Revision, change, Decision: decision.Index, Applied: apply.Position), null);
                terminal = apply with { Step = RangeGeometryStep.Release, Position = Next(), Publication = new HandoffLogPosition(_catalog.Revision, 1) };

                // The source retirement and the new owner's fence can have identical Raft coordinates.
                // Use an actual earlier position in this owner's log, then vary only the attempt at the correct position.
                _ = await Assert.That(fence.Barrier.Follows(in priorOwnerPosition)).IsTrue();
                _ = await Assert.That(RangeParticipant.Geometry.AuthorizesGeometry(Actor, terminal with { Barrier = priorOwnerPosition })).IsFalse();
                var staleAttempt = change with { Attempt = retirement.Identity.Attempt };
                _ = await Assert.That(RangeParticipant.Geometry.AuthorizesGeometry(Actor, terminal with { Change = staleAttempt })).IsFalse();
                await ApplyAsync(terminal, GeometryStep.Release);
            }

            return (decision, terminal);
        }

        private async Task VerifyRestoreAsync(RangeInstall oldDisk, ReplicaLogRecord compare, RangeGrantState[] grants, RangeChange change, RangeGeometryRecord terminal)
        {
            var log = _owner.LeaderLog;
            log.BindRangeCapture(Cluster, Actor.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(_owner.Index, _token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            var snapshot = await log.ReadRangeImageAsync(_token);
            _ = await Assert.That(snapshot!.Applied).IsEqualTo(terminal.Position);
            _ = await Assert.That(oldDisk.IsCurrent()).IsFalse();
            _ = await Assert.That(new RangeInstall(snapshot, () => _catalog, _local.Payload).IsCurrent()).IsTrue();
            _actor = Participant();
            _current = await RestoreOwnerAsync();
            CheckServing(true);
            await CheckHistoryAsync(compare, grants);
            var expected = _abort ? change.Parents : change.Successors;
            _ = await Assert.That(Prefix.Image.Owned.AsSpan().SequenceEqual(expected.AsSpan())).IsTrue();
            _ = await Assert.That(_catalog.Ranges!.Routes.AsSpan().SequenceEqual(expected.AsSpan())).IsTrue();
            _ = await Assert.That(RangeParticipant.Geometry.AuthorizesGeometry(Actor, terminal with { Position = Next() })).IsFalse();
        }

        private async Task CheckCleanupAsync(RangeParticipant sender, RangeTransferRecord retirement, HandoffLogPosition decision, RangeGeometryRecord terminal, RangeChange change)
        {
            _ = await Assert.That(sender.Authorizes(retirement with { Position = new HandoffLogPosition(_source.Index + 1, _source.Term) })).IsFalse();
            _ = await Assert.That(Actor.Authorizes(retirement with { Position = Next() })).IsFalse();
            var staleCleanup = new RangeCatalogCommand(
                RangeCatalogAction.Release,
                _catalog.Revision,
                _move,
                Decision: decision.Index,
                Cleanup: terminal.Position);
            _ = await Assert.That(RangeDecisionLedger.Apply(_catalog, staleCleanup, _catalog.Revision + 1, 1).Revision).IsEqualTo(_catalog.Revision);
            foreach (var span in _abort ? change.Parents : change.Successors)
                _events.Add(new RangeGeometryEvent(_events.Count + 1, GeometryStep.Serve, C, 1, Authority: Span(span), Term: _owner.Term, Applied: _owner.Index));
            GeometrySpan[] initial = [Span(Left), Span(Right)];
            _ = await Assert.That(RangeGeometryTrace.Replay(initial, _events, _events.Count, true)).IsTrue();
            _events[^1] = _events[^1] with { Authority = Span(_abort ? _stale.Successors[0] : _move.Successors[0]) };
            _ = await Assert.That(RangeGeometryTrace.Replay(initial, _events, _events.Count, true)).IsFalse();
        }

        private RangeParticipant Participant() => new(Cluster, C, () => _catalog, _local.Payload, static (_, _) => Task.CompletedTask);

        private HandoffLogPosition Next() => new(_owner.Index + 1, _owner.Term);

        private async Task<RangeServingPrefix> RestoreOwnerAsync() => await Actor.RestoreAsync(_owner.LeaderLog, _owner.Index, _token) ?? Utils.ThrowHelper.Throw<RangeServingPrefix>(new InvalidDataException("Missing merge prefix."));

        private void CheckServing(bool serving)
        {
            if (Prefix.Covers(Cluster, _owner.Index, 1, _owner.Term, "cache", Expiring) != serving ||
                Prefix.Covers(Cluster, _owner.Index, 1, _owner.Term, "cache", Resident) != serving)
                throw new InvalidDataException("Merge exposed one or both intervals at the wrong boundary.");
        }

        private void Recovered(Group group, RangeServingPrefix recovered)
        {
            _events.Add(new RangeGeometryEvent(_events.Count + 1, GeometryStep.Crash, recovered.Image.Group, 1));
            _events.Add(new RangeGeometryEvent(
                _events.Count + 1,
                GeometryStep.Recover,
                recovered.Image.Group,
                1,
                Term: group.Term,
                Applied: group.Index,
                Recoverable: group.Authorized && recovered.Image.Applied == new HandoffLogPosition(group.Index, group.Term)));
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

        private void RejectReservation(RangeChange proposal)
        {
            var command = new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Revision, proposal);
            if (RangeDecisionLedger.Apply(_catalog, command, _catalog.Revision + 1, 1).Revision != _catalog.Revision)
                throw new InvalidDataException("The catalog accepted stale or unproven colocation.");
        }

        private async Task ApplyAsync(RangeGeometryRecord item, GeometryStep step)
        {
            _ = await Assert.That(RangeParticipant.Geometry.AuthorizesGeometry(Actor, item)).IsTrue();
            _current = await _owner.ApplySplitAsync(item, Actor, _token);
            _events.Add(new RangeGeometryEvent(
                _events.Count + 1,
                step,
                C,
                1,
                _plan,
                Term: Prefix.Image.Applied.Term,
                Applied: Prefix.Image.Applied.Index,
                Recoverable: step == GeometryStep.Activate));
        }

        private async Task CheckHistoryAsync(ReplicaLogRecord compare, RangeGrantState[] grants)
        {
            var image = Prefix.Image;
            _ = await Assert.That(image.Floors.Length).IsEqualTo(2);
            _ = await Assert.That(image.Floors[0]).IsEqualTo(_leftFloor);
            _ = await Assert.That(image.Floors[1]).IsEqualTo(_rightFloor);
            _ = await Assert.That(image.Receipts.Length).IsEqualTo(5);
            _ = await Assert.That(image.Imports.Length).IsEqualTo(4);
            _ = await Assert.That(RangeGrantCheckpoint.Pack(C, image.Applied, image.Grants).AsSpan()
                .SequenceEqual(RangeGrantCheckpoint.Pack(C, image.Applied, grants))).IsTrue();
            _ = await Assert.That(_local.Values.Count).IsEqualTo(2);
            _ = await Assert.That(_local.GetEntryRaw(new CacheKey("cache", Deleted), _token)).IsNull();
            _ = await Assert.That(_local.Values[new CacheKey("cache", Expiring)].ExpiresUtc).IsEqualTo(Deadline);
            _ = await Assert.That(_local.Values[new CacheKey("cache", Resident)].ExpiresUtc).IsNull();
            var now = DateTimeOffset.FromUnixTimeMilliseconds(Issued + 500);
            var prior = Request(Deleted, compare.OperationId);
            _ = await Assert.That(prior.LookupRange(image, now.AddMinutes(-1), out var saved)).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(saved.OutcomePayload)).IsTrue();
            _ = await Assert.That(Request(Resident, compare.OperationId).LookupRange(image, now, out _)).IsEqualTo(GroupIdempotencyLookup.Mismatch);
            var newId = Guid.CreateVersion7(DateTimeOffset.FromUnixTimeMilliseconds(Issued)).ToString("N");
            _ = await Assert.That(Request(Expiring, newId).LookupRange(image, now, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
            _ = await Assert.That(Request(Resident, newId).LookupRange(image, now, out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
            return;

            ReplicaCommitRequestBase Request(string key, string id)
            {
                return new ReplicaStateCommitRequest<byte[]>(
                    ("cache", id, key),
                    compare.OperationFingerprint.ToArray(),
                    static value => value,
                    static (_, _, _, _) => throw new InvalidOperationException("A duplicate must not prepare a fresh write."));
            }
        }

        private async Task<RangeTransferRecord> ColocateAsync(RangeParticipant sender)
        {
            var identity = RangeHandoffProof.Identity(Cluster, _move);
            Decide(new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Revision, _move), GeometryStep.Reserve);
            var freeze = await AppendAsync(identity.Attempt, _source, sender, RangeHandoffProgress.ParticipantStep(_catalog, identity, null, null), GeometryStep.Fence);
            await using var export = await sender.ExportAsync(freeze, _token);
            var manifest = await RangeTransferChunks.SendAsync(
                freeze,
                export,
                export.Length,
                async (sequence, data, digest, ct) =>
                {
                    _ = ct;
                    var chunk = new RangeTransferRecord(identity, default, RangeTransferStep.Chunk, freeze.Position, sequence, digest, data);
                    _ = await AppendAsync(identity.Attempt, _owner, Actor, chunk, null);
                },
                _token);
            var sealRecord = new RangeTransferRecord(
                identity,
                default,
                RangeTransferStep.Seal,
                freeze.Position,
                manifest.Count,
                manifest.Digest);
            var seal = await AppendAsync(identity.Attempt, _owner, Actor, sealRecord, GeometryStep.Seal);
            Decide(RangeHandoffProgress.CatalogStep(_catalog, identity, freeze, seal, manifest), GeometryStep.Decide);
            var activation = await AppendAsync(
                identity.Attempt,
                _owner,
                Actor,
                RangeHandoffProgress.ParticipantStep(_catalog, identity, freeze, seal),
                GeometryStep.Activate);
            Decide(RangeHandoffProgress.CatalogStep(_catalog, identity, freeze, activation, null), GeometryStep.Publish);
            var publish = await AppendAsync(identity.Attempt, _owner, Actor, RangeHandoffProgress.ParticipantStep(_catalog, identity, freeze, activation), null);
            var retire = await AppendAsync(
                identity.Attempt,
                _source,
                sender,
                RangeHandoffProgress.ParticipantStep(_catalog, identity, freeze, publish),
                GeometryStep.Release);
            Decide(RangeHandoffProgress.CatalogStep(_catalog, identity, retire, publish, null), GeometryStep.Finish);
            _ = await Assert.That(_original.Values.Count).IsEqualTo(0);
            return retire;
        }

        private async Task<RangeTransferRecord> AppendAsync(Guid attempt, Group group, RangeParticipant participant, RangeTransferRecord command, GeometryStep? step)
        {
            var position = new HandoffLogPosition(group.Index + 1, group.Term);
            var record = command with
            {
                Position = position,
                Freeze = command.Step == RangeTransferStep.Freeze ? position : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? position : command.Seal,
            };
            _ = await Assert.That(participant.Authorizes(record)).IsTrue();
            await group.CommitRecoveryIntentAsync(record, _token);
            var state = await participant.ApplyAsync(record, _token);
            _ = await Assert.That((await group.LeaderLog.AdvanceAppliedAsync(position.Index, _token)).Success).IsTrue();
            if (record.Group == C)
            {
                _current = state;
            }
            else if (step == GeometryStep.Release)
            {
                // Cleanup transfers ownership and retries, not the ten unused units.
                _ = await Assert.That(state.Image.Owned.Length).IsEqualTo(0);
                _ = await Assert.That(state.Image.Receipts.Length).IsEqualTo(0);
                _ = await Assert.That(state.Image.Grants[0].Effective).IsEqualTo(10);
                _ = await Assert.That(RangeRetirementDriver.IsEmpty(state)).IsFalse();
            }

            if (step != null)
            {
                _events.Add(new RangeGeometryEvent(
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
    }

    private sealed partial class Group
    {
        internal async Task SeedMergeFloorAsync(RangeRejectionFloor floor, CancellationToken token)
        {
            foreach (IFollowerLog log in Logs)
            {
                var previous = await log.ReadRangeImageAsync(token) ?? Utils.ThrowHelper.Throw<RangeGroupImage>(new InvalidDataException("Missing initial retry interval."));
                var checkpoint = previous with { Applied = new HandoffLogPosition(Index, Term), Floors = [floor] };
                Fixture.BindCheckpoint(log, checkpoint);
                _ = await Assert.That(await log.CompactThroughAsync(Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }
        }

        internal async Task WriteMergeEntryAsync(RangeRoute route, string key, RecoveryCache cache, long issued, DateTime? deadline, CancellationToken token)
        {
            var hash = RangePartitioner.Hash(key);
            if (!Authorized || route.Owner != GroupId || hash < route.Start || hash >= route.End)
                throw new InvalidDataException("A merge fixture wrote outside its ownership.");
            var value = new NodeCacheEntry<StoredValue>(StoredValue.FromText(key), Convert.ToInt64(Index) + 1, deadline);
            var time = DateTimeOffset.FromUnixTimeMilliseconds(issued);
            var operation = Guid.CreateVersion7(time).ToString("N");
            var record = new ReplicaLogRecord(
                Index + 1,
                Term,
                operation,
                "cache",
                ReplicaOperationFingerprints.Set(operation, "cache", key, value),
                GroupRecordKinds.UserMutation,
                "cache",
                Encoding.UTF8.GetBytes(key),
                ReplicaMutationKinds.Set,
                ReplicaCacheApplier.EncodeEntry(value),
                ReplicaOutcomeCodec.Applied,
                deadline?.Ticks ?? 0,
                time.UtcTicks,
                0);
            await CommitAsync(new RangeMutationCodec(Cluster, route, 1).Encode(in record), token);
            await cache.SetEntryAsync(
                operation,
                new CacheKey("cache", key),
                value.WithReplicaOrigin(new ReplicaEntryOrigin(GroupId, Index)),
                null,
                (true, null),
                token);
        }
    }
}
