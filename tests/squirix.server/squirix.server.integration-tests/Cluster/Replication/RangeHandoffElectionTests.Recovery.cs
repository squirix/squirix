using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.ProtocolModel;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
    /// <summary>X08/X10/X18/X24. Project durable RF3 records, with a controlled cache interrupt and real replacement votes.</summary>
    /// <param name="cut">Minus one loses the sealing disk before activation. Other values stop the install after that many writes.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(-1)]
    [Arguments(0)]
    [Arguments(1)]
    [Arguments(2)]
    public async Task RecoverRangeAfterTargetLoss(int cut, CancellationToken token)
    {
        using var root = new TempDirectory("recover-range");
        using var sourceDisk = new TempDirectory("recover-source");
        using var sealingDisk = new TempDirectory("recover-sealer");
        await using var source = new Group(root, A);
        await using var target = new Group(root, C);
        await new LossRecovery(source, target, cut, token).RunAsync(sourceDisk, sealingDisk);
    }

    private sealed class LossRecovery
    {
        private readonly Group _source;
        private readonly Group _target;
        private readonly int _cut;
        private readonly CancellationToken _token;
        private readonly RangeChange _change;
        private readonly RangeTransferIdentity _identity;
        private readonly List<RangeGeometryEvent> _events;
        private readonly GeometryPlan _plan;
        private readonly RecoveryCache _original;
        private readonly RecoveryCache _interrupted;
        private readonly RecoveryCache _survivor;
        private CatalogCheckpoint _catalog;

        internal LossRecovery(Group source, Group target, int cut, CancellationToken token)
        {
            _source = source;
            _target = target;
            _cut = cut;
            _token = token;
            _change = Fixture.Move(80, Left, C);
            _identity = RangeHandoffProof.Identity(Cluster, _change);
            _events = [];
            _plan = new GeometryPlan(_identity.Attempt, GeometryAction.Move, Span(Left), null, Span(_change.Successors[0]), null, 1, 1);
            _catalog = Fixture.Create();
            _original = new RecoveryCache(-1);
            _interrupted = new RecoveryCache(_cut);
            _survivor = new RecoveryCache(-1);
        }

        internal async Task RunAsync(string sourceDisk, TempDirectory sealingDisk)
        {
            await _source.OpenRecoveryGroupAsync(Left, sourceDisk, _token);
            await _target.OpenRecoveryGroupAsync(Right, sealingDisk, _token);
            var sender = Participant(A, _original);
            var recipient = Participant(C, _interrupted);
            var initial = await sender.RestoreAsync(_source.LeaderLog, _source.Index, _token);
            var cold = await recipient.RestoreAsync(_target.LeaderLog, _target.Index, _token);
            Recovered(initial!, _source);
            Recovered(cold!, _target);

            string[] names = ["abc", FindOther()];
            foreach (var name in names)
                await _source.WriteRecoveryValueAsync(name, _original, _token);
            var removed = FindOther("removed");
            var compare = await _source.ConditionalThenDeleteAsync(removed, _original, _cut < 1, _token);
            var before = await sender.RestoreAsync(_source.LeaderLog, _source.Index, _token);
            _ = await Assert.That(before!.Image.Receipts.Length).IsEqualTo(5);
            Decide(new RangeCatalogCommand(RangeCatalogAction.Reserve, _catalog.Revision, _change), GeometryStep.Reserve);
            var reserved = _catalog;
            var freeze = await AppendAsync(_source, sender, RangeHandoffProgress.ParticipantStep(_catalog, _identity, null, null));
            Observed(GeometryStep.Fence, freeze, freeze);
            var (seal, manifest, commit) = await SealAsync(freeze, sender, recipient);
            var candidate = Participant(C, _survivor);
            var activation = await RecoverActivationAsync(candidate, recipient, freeze, seal, removed, names);
            var elected = await ReelectAsync(candidate, sealingDisk, seal);
            if (_cut < 0)
            {
                _ = await Assert.That(elected!.ForkReplay().Latest(_identity.Attempt)).IsEqualTo(seal);
                activation = await AppendAsync(_target, candidate, activation);
                Observed(GeometryStep.Activate, activation, freeze);
            }

            _ = await Assert.That(_survivor.Values.Count).IsEqualTo(2);
            foreach (var name in names)
            {
                var installed = _survivor.Values[new CacheKey("cache", name)];
                _ = await Assert.That(installed.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(C, activation.Position.Index));
                _ = await Assert.That(installed.Version).IsEqualTo(_original.Values[new CacheKey("cache", name)].Version);
            }

            Decide(RangeHandoffProgress.CatalogStep(_catalog, _identity, freeze, activation, null), GeometryStep.Publish);
            var publish = await AppendAsync(_target, candidate, RangeHandoffProgress.ParticipantStep(_catalog, _identity, freeze, activation));
            var retire = await AppendAsync(_source, sender, RangeHandoffProgress.ParticipantStep(_catalog, _identity, freeze, publish));
            Observed(GeometryStep.Release, retire, freeze);
            Decide(RangeHandoffProgress.CatalogStep(_catalog, _identity, retire, publish, null), GeometryStep.Finish);
            await VerifyRestoredAsync(candidate, reserved, compare, removed, before, names);
            await VerifyTraceAsync(commit, manifest);
        }

        private static GeometrySpan Span(RangeRoute route) => new(route.Id, route.Start, route.End, route.Owner, route.Epoch);

        private static string FindOther(string prefix = "key")
        {
            for (var i = 0; i < 128; i++)
            {
                var key = $"{prefix}-{i}";
                if (RangePartitioner.Hash(key) < Left.End)
                    return key;
            }

            throw new InvalidDataException("Missing second left-hand key.");
        }

        private async Task<(RangeTransferRecord Seal, RangeTransferManifest Manifest, RangeCatalogCommand Commit)> SealAsync(
            RangeTransferRecord freeze,
            RangeParticipant sender,
            RangeParticipant recipient)
        {
            RangeTransferManifest manifest;
            await using (var export = await sender.ExportAsync(freeze, _token))
            {
                manifest = await RangeTransferChunks.SendAsync(
                    freeze,
                    export,
                    export.Length,
                    async (sequence, data, digest, ct) =>
                    {
                        _ = ct;
                        var chunk = new RangeTransferRecord(_identity, default, RangeTransferStep.Chunk, freeze.Position, sequence, digest, data);
                        _ = await AppendAsync(_target, recipient, chunk);
                    },
                    _token);
            }

            var seal = await AppendAsync(_target, recipient, new RangeTransferRecord(
                _identity,
                default,
                RangeTransferStep.Seal,
                freeze.Position,
                manifest.Count,
                manifest.Digest));
            Observed(GeometryStep.Seal, seal, freeze);
            var commit = RangeHandoffProgress.CatalogStep(_catalog, _identity, freeze, seal, manifest);
            Decide(commit, GeometryStep.Decide);
            return (seal, manifest, commit);
        }

        private async Task<RangeTransferRecord> RecoverActivationAsync(
            RangeParticipant candidate,
            RangeParticipant recipient,
            RangeTransferRecord freeze,
            RangeTransferRecord seal,
            string removed,
            string[] names)
        {
            var recovered = await candidate.RestoreAsync(_target.RecoveryCandidate, seal.Position.Index, _token);
            _ = await Assert.That(recovered!.ForkReplay().Latest(_identity.Attempt)).IsEqualTo(seal);
            var activation = RangeHandoffProgress.ParticipantStep(_catalog, _identity, freeze, seal);
            if (_cut >= 0)
            {
                var held = await recipient.RestoreAsync(_target.LeaderLog, seal.Position.Index, _token);
                activation = activation with { Position = new HandoffLogPosition(_target.Index + 1, _target.Term) };
                _ = await Assert.That(recipient.Authorizes(activation)).IsTrue();
                await _target.CommitRecoveryIntentAsync(activation, _token);
                var apply = recipient.ApplyAsync(activation, _token).AsTask();
                try
                {
                    if (await Task.WhenAny(apply, _interrupted.Paused.Task).WaitAsync(_token) == apply)
                        throw new InvalidDataException("Activation did not reach the requested interruption.", apply.Exception);
                    _ = await Assert.That(_interrupted.Values.Count).IsEqualTo(_cut);
                    _ = await Assert.That(recipient.Capture(_target.Index).IsEmpty).IsTrue();
                    _ = await Assert.That(recipient.Capture(seal.Position.Index).IsEmpty).IsTrue();
                    _ = await Assert.That((await _target.LeaderLog.GetStatusAsync(_token)).LastAppliedIndex).IsEqualTo(seal.Position.Index);
                    foreach (var name in names)
                        _ = await Assert.That(held!.Covers(Cluster, seal.Position.Index, 1, seal.Position.Term, "cache", name)).IsFalse();
                    _ = await Assert.That(held!.Covers(Cluster, seal.Position.Index, 1, seal.Position.Term, "cache", removed)).IsFalse();
                }
                finally
                {
                    _ = _interrupted.Resume.TrySetResult();
                }

                try
                {
                    _ = await apply;
                    Assert.Fail("The interrupted installation must fail.");
                }
                catch (IOException error)
                {
                    _ = await Assert.That(error).IsTypeOf<IOException>();
                }

                var committed = await _target.RecoveryCandidate.ReadEntriesAsync(activation.Position.Index, 1, _token);
                _ = await Assert.That(committed.CommitIndex).IsEqualTo(activation.Position.Index);
                recovered = await candidate.ApplyAsync(RangeTransferRecord.Decode(committed.Entries[0].PayloadSpan), _token);
                _ = await _target.RecoveryCandidate.AdvanceAppliedAsync(activation.Position.Index, _token);
                _ = await Assert.That(recovered.ForkReplay().Pins(activation.Position.Index)).IsTrue();
                activation = recovered.ForkReplay().Latest(_identity.Attempt)!;
                Observed(GeometryStep.Activate, activation, freeze);
            }

            return activation;
        }

        private async Task<RangeServingPrefix?> ReelectAsync(RangeParticipant candidate, TempDirectory sealingDisk, RangeTransferRecord seal)
        {
            await _target.IsolateAsync(_token);
            await _target.LeaderLog.DisposeAsync();
            sealingDisk.Dispose();
            _ = await Assert.That(Directory.Exists(sealingDisk)).IsFalse();
            _ = await Assert.That((await _target.RecoveryCandidate.AdvanceAppliedAsync(_target.Index, _token)).Success).IsTrue();
            await _target.ReplaceAsync(_token);
            _ = await Assert.That(_target.Term).IsGreaterThan(seal.Position.Term);
            var elected = await candidate.RestoreAsync(_target.LeaderLog, _target.Index, _token);
            Recovered(elected!, _target);
            return elected;
        }

        private async Task VerifyRestoredAsync(
            RangeParticipant candidate,
            CatalogCheckpoint reserved,
            ReplicaLogRecord compare,
            string removed,
            RangeServingPrefix before,
            string[] names)
        {
            var log = _target.LeaderLog;
            log.BindRangeCapture(Cluster, candidate.Capture);
            _ = await Assert.That(await log.CompactThroughAsync(_target.Index, _token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            var terminal = _catalog;
            _catalog = reserved;
            try
            {
                _ = await Participant(C, _survivor).RestoreAsync(log, _target.Index, _token);
                Assert.Fail("A reservation alone must not restore the compacted participant.");
            }
            catch (ReplicaUnseededException error)
            {
                _ = await Assert.That(error).IsTypeOf<ReplicaUnseededException>();
            }

            _catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(terminal));
            var restored = await Participant(C, _survivor).RestoreAsync(log, _target.Index, _token);
            _ = await Assert.That(restored!.Image.Imports.Length).IsEqualTo(5);
            _ = await Assert.That(restored.Image.Receipts.Length).IsEqualTo(5);

            // Retry at the elected target using the actual operation ID and committed fingerprint.
            // A missing value does not mean the earlier conditional update may run again.
            var request = Retry(compare.OperationFingerprint.ToArray());
            var now = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_500);
            _ = await Assert.That(restored.Covers(Cluster, _target.Index, 1, _target.Term, "cache", removed)).IsTrue();
            _ = await Assert.That(request.LookupRange(restored.Image, now, out var saved)).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(saved.OutcomePayload)).IsTrue();
            _ = await Assert.That(Retry([1]).LookupRange(restored.Image, now, out _)).IsEqualTo(GroupIdempotencyLookup.Mismatch);
            _ = await Assert.That(_survivor.GetEntryRaw(new CacheKey("cache", removed), _token)).IsNull();
            _ = await Assert.That(_survivor.Values.Count).IsEqualTo(2);

            for (var i = 0; i < names.Length; i++)
            {
                _ = await Assert.That(restored.Covers(Cluster, _target.Index, 1, _target.Term, "cache", names[i])).IsTrue();
                _ = await Assert.That(restored.Image.Receipts[i].OperationId).IsEqualTo(before.Image.Receipts[i].OperationId);
            }

            return;

            ReplicaCommitRequestBase Retry(byte[] fingerprint)
            {
                return new ReplicaStateCommitRequest<byte[]>(
                    ("cache", compare.OperationId, removed),
                    fingerprint,
                    static value => value,
                    static (_, _, _, _) => throw new InvalidOperationException("A duplicate must not prepare a fresh write."));
            }
        }

        private async Task VerifyTraceAsync(RangeCatalogCommand commit, RangeTransferManifest manifest)
        {
            foreach (var stale in new[] { commit, new RangeCatalogCommand(RangeCatalogAction.Abort, _catalog.Revision, _change) })
            {
                var unchanged = RangeDecisionLedger.Apply(_catalog, stale with { ExpectedRevision = _catalog.Revision }, _catalog.Revision + 1, 2);
                _ = await Assert.That(unchanged.Revision).IsEqualTo(_catalog.Revision);
            }

            var fault = _cut == -1 ? "lost-sealing-disk" : $"interrupted-after-{_cut}";
            var expected = new RangeTraceManifest(Cluster, Fixture.Id(150 + _cut), "range-recovery", 14, fault);
            GeometrySpan[] initialMap = [Span(Left), Span(Right)];
            var frames = _events.ConvertAll(e => new RangeTraceFrame<RangeGeometryEvent>(
                1,
                Cluster,
                expected.Run,
                expected.Revision,
                Convert.ToInt32(e.Sequence),
                _identity.Attempt,
                manifest.Digest,
                e.Step == GeometryStep.Recover && e.Group == C && e.Term == _target.Term ? fault : null,
                e));
            _ = await Assert.That(RangeTraceReplay.Check(expected, frames, new RangeGeometryTrace(initialMap).Observe)).IsNull();
            _ = await Assert.That(RangeGeometryTrace.Replay(initialMap, _events, expected.Count, true)).IsTrue();
            var at = frames.FindIndex(static e => e.Event.Step == GeometryStep.Activate);
            frames[at] = frames[at] with { Event = frames[at].Event with { Recoverable = false } };
            _ = await Assert.That(RangeTraceReplay.Check(expected, frames, new RangeGeometryTrace(initialMap).Observe)?.Position).IsEqualTo(Convert.ToInt64(at) + 1);
        }

        private RangeParticipant Participant(Guid group, RecoveryCache cache) => new(Cluster, group, () => _catalog, cache.Payload, static (_, _) => Task.CompletedTask);

        private void Recovered(RangeServingPrefix state, Group group)
        {
            var image = state.Image;
            _events.Add(new RangeGeometryEvent(_events.Count + 1, GeometryStep.Crash, image.Group, image.Configuration));
            _events.Add(new RangeGeometryEvent(
                _events.Count + 1,
                GeometryStep.Recover,
                image.Group,
                image.Configuration,
                Term: group.Term,
                Applied: image.Applied.Index,
                Recoverable: group.Authorized && image.Applied.Index == group.Index && image.Applied.Term == group.Term));
        }

        private void Observed(GeometryStep step, RangeTransferRecord record, RangeTransferRecord freeze)
        {
            _events.Add(new RangeGeometryEvent(
                _events.Count + 1,
                step,
                record.Group,
                record.Group == A ? record.Identity.SourceConfiguration : record.Identity.TargetConfiguration,
                _plan,
                Term: record.Position.Term,
                Applied: record.Position.Index,
                Recoverable: record.Identity == _identity && record.Freeze == freeze.Position));
        }

        private void Decide(RangeCatalogCommand command, GeometryStep step)
        {
            var next = RangeDecisionLedger.Apply(_catalog, command, _catalog.Revision + 1, 1);
            if (next.Revision != _catalog.Revision + 1)
                throw new InvalidDataException("The catalog refused an expected transition.");
            _catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
            _events.Add(new RangeGeometryEvent(_events.Count + 1, step, RangeGeometryTrace.Catalog, 1, _plan, Term: 1, Applied: _catalog.Revision));
        }

        private async Task<RangeTransferRecord> AppendAsync(Group group, RangeParticipant participant, RangeTransferRecord command)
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
            if (record.Step is RangeTransferStep.Activate or RangeTransferStep.Seal)
                _ = await Assert.That(state.ForkReplay().Pins(position.Index)).IsTrue();
            return state.ForkReplay().Latest(_identity.Attempt)!;
        }
    }

    private sealed partial class Group
    {
        internal FollowerLog RecoveryCandidate => Logs[1];

        internal async Task OpenRecoveryGroupAsync(RangeRoute initial, string leaderRoot, CancellationToken token)
        {
            await Logs[0].DisposeAsync();
            Logs[0] = NewLog();
            foreach (var log in Logs)
                await log.OpenSeededAsync(token);
            var voting = new ReplicaVotingConfiguration(3, 7, 7);
            await CommitAsync(ReplicaVotingRecordCodec.Encode(new ReplicaVotingRecord(1, 1, [.. Members], in voting)), token);
            var image = new RangeGroupImage(Cluster, GroupId, 1, new HandoffLogPosition(1, 1), [initial], [new RangeRejectionFloor(initial.Start, initial.End, -1)], [], [])
            {
                Grants = [new RangeGrantState("cache", 1, 20, 10, 10, 0, [])],
            };
            foreach (IFollowerLog log in Logs)
            {
                Fixture.BindCheckpoint(log, image);
                _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }

            await Logs[0].DisposeAsync();
            Logs[0] = NewLog();
            await Logs[0].OpenAsync(token);
            await ElectAsync(token);
            return;

            FollowerLog NewLog()
            {
                return new FollowerLog(
                leaderRoot,
                Key,
                GroupComposition.Create(Key),
                NullLogger<FollowerLog>.Instance,
                new FollowerLogOptions { LocalNodeId = Members[0], TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System },
                Cluster);
            }
        }

        internal async Task WriteRecoveryValueAsync(string key, RecoveryCache cache, CancellationToken token)
        {
            if (!Authorized || GroupId != A || RangePartitioner.Hash(key) >= Left.End)
                throw new InvalidDataException("A recovery value requires the current source.");
            var value = new NodeCacheEntry<StoredValue>(StoredValue.FromText(key), Convert.ToInt64(Index) + 1);
            var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000 + Convert.ToInt64(Index));
            var operation = Guid.CreateVersion7(time).ToString("N");
            var record = new ReplicaLogRecord(
                Index + 1,
                Term,
                operation,
                "cache",
                ReplicaOperationFingerprints.Set(operation, "cache", key, value),
                GroupRecordKinds.UserMutation,
                "cache",
                System.Text.Encoding.UTF8.GetBytes(key),
                ReplicaMutationKinds.Set,
                ReplicaCacheApplier.EncodeEntry(value),
                ReplicaOutcomeCodec.Applied,
                0,
                time.UtcTicks,
                0);
            await CommitAsync(new RangeMutationCodec(Cluster, Left, 1).Encode(in record), token);
            await cache.SetEntryAsync(operation, new CacheKey("cache", key), value.WithReplicaOrigin(new ReplicaEntryOrigin(A, Index)), null, (true, null), token);
        }

        internal async Task<ReplicaLogRecord> ConditionalThenDeleteAsync(string name, RecoveryCache cache, bool loseReply, CancellationToken token)
        {
            // X13/X22. Check the effect independently of the reply, then delete the key so replay is observable.
            await WriteRecoveryValueAsync(name, cache, token);
            var key = new CacheKey("cache", name);
            var current = cache.Values[key];
            var requested = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42))
            {
                ExpectedVersion = new ReplicaEntryVersion(current.CurrentVersion),
            };
            var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000 + Convert.ToInt64(Index));
            var operation = Guid.CreateVersion7(time).ToString("N");
            var decision = ReplicaMutationDecisions.DecideReplaceEntry(current, requested, time.UtcDateTime);
            var encoded = new byte[decision.Entry!.EncodedLength];
            _ = decision.Entry.WriteTo(encoded);
            var cas = new ReplicaLogRecord(
                Index + 1,
                Term,
                operation,
                "cache",
                ReplicaOperationFingerprints.ReplaceEntry(operation, "cache", name, requested),
                GroupRecordKinds.UserMutation,
                "cache",
                System.Text.Encoding.UTF8.GetBytes(name),
                ReplicaMutationKinds.Update,
                encoded,
                decision.Outcome,
                decision.ExpiresUtcTicks,
                time.UtcTicks,
                0);
            var codec = new RangeMutationCodec(Cluster, Left, 1);
            await CommitAsync(codec.Encode(in cas), token);
            if (!loseReply)
                _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(cas.OutcomePayload)).IsTrue();

            var read = await RecoveryCandidate.ReadEntriesAsync(Index, 1, token);
            _ = await Assert.That(read.CommitIndex).IsEqualTo(Index);
            var actual = RangeMutationCodec.Read(read.Entries[0].Payload, new HandoffLogPosition(Index, Term), out var authority);
            _ = await Assert.That(authority).IsEqualTo(codec);
            _ = ReplicaCacheApplier.Resolve(in actual, out var updated, out _);
            cache.Values[key] = updated!.WithReplicaOrigin(new ReplicaEntryOrigin(A, Index));
            _ = await Assert.That(cache.GetEntryRaw(key, token)!.Value.Integer).IsEqualTo(42L);
            _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(ReplicaMutationDecisions.DecideReplaceEntry(
                cache.Values[key], requested, time.UtcDateTime).Outcome)).IsFalse();

            var remove = cache.PrepareRemoval(key, time.AddMilliseconds(1), cas.KeyPayload, Index + 1, Term);
            await CommitAsync(codec.Encode(in remove), token);
            cache.Delete(key, token);
            return cas;
        }

        internal async Task CommitRecoveryIntentAsync(RangeTransferRecord command, CancellationToken token)
        {
            if (!Authorized || command.Group != GroupId || command.Position != new HandoffLogPosition(Index + 1, Term))
                throw new InvalidDataException("Unexpected recovery intent.");
            var entry = new FollowerLogEntry(Index + 1, Term, command.Encode());
            var append = new FollowerLogAppendRequest(Members[Leader], Term, Index, LastTerm, Index, new[] { entry });
            for (var i = Leader; i < Logs.Length; i++)
            {
                if (!(await Logs[i].AppendAsync(append, token)).Success)
                    throw new InvalidDataException("A recovery intent failed to replicate.");
            }

            for (var i = Leader; i < Logs.Length; i++)
            {
                if (!(await Logs[i].AdvanceCommitAsync(entry.LogIndex, token)).Success)
                    throw new InvalidDataException("Failed to commit a replicated recovery intent.");
            }

            Index = entry.LogIndex;
            LastTerm = Term;
        }
    }

    private sealed class RecoveryCache : IReplicaCacheMutations<StoredValue>, ICacheRawReader<StoredValue>
    {
        private readonly NodeCache<SlotValue> _index = new(TimeProvider.System, null, (null, true));
        private readonly int _cut;

        internal RecoveryCache(int cut)
        {
            _cut = cut;
            Payload = new RangeTransferPayload(_index.RangeKeys(), this, this);
        }

        internal RangeTransferPayload Payload { get; }

        internal Dictionary<CacheKey, NodeCacheEntry<StoredValue>> Values { get; } = [];

        internal TaskCompletionSource Paused { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Resume { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public NodeCacheEntry<StoredValue>? GetEntryRaw(CacheKey key, CancellationToken cancellationToken) => Values.GetValueOrDefault(key);

        public ValueTask<bool> RemoveAsync(
            string operationId,
            CacheKey cacheKey,
            bool replicaApply,
            CancellationToken cancellationToken,
            object? scope = null,
            ReplicaEntryOrigin retiredThrough = default)
        {
            var origin = Values[cacheKey].ReplicaOrigin;
            return ValueTask.FromResult(origin.Group == retiredThrough.Group && origin.Index <= retiredThrough.Index && Values.Remove(cacheKey));
        }

        public async ValueTask SetEntryAsync(
            string operationId,
            CacheKey cacheKey,
            NodeCacheEntry<StoredValue> entry,
            int? encodedLength,
            (bool ReplicaApply, object? Scope) mutation,
            CancellationToken cancellationToken)
        {
            if (_cut == 0)
                await InterruptAsync(cancellationToken);
            Values.Add(cacheKey, entry);
            _index.Set(new SlotKey(cacheKey.Namespace, cacheKey.Key), new SlotEntry<SlotValue>(SlotValue.FromText(cacheKey.Key)), cancellationToken);
            if (Values.Count == _cut)
                await InterruptAsync(cancellationToken);
        }

        internal void Delete(CacheKey key, CancellationToken token)
        {
            if (!_index.Remove(new SlotKey(key.Namespace, key.Key), token) || !Values.Remove(key))
                throw new InvalidOperationException("Expected a live key for the committed deletion.");
        }

        internal ReplicaLogRecord PrepareRemoval(CacheKey key, DateTimeOffset time, ReadOnlyMemory<byte> payload, ulong index, ulong term)
        {
            var removeId = Guid.CreateVersion7(time).ToString("N");
            var deletion = ReplicaMutationDecisions.DecideRemove(Values[key], time.UtcDateTime);
            return new ReplicaLogRecord(
                index,
                term,
                removeId,
                "cache",
                ReplicaOperationFingerprints.Remove(removeId, "cache", key.Key),
                GroupRecordKinds.UserMutation,
                "cache",
                payload,
                ReplicaMutationKinds.Remove,
                default,
                deletion.Outcome,
                0,
                time.UtcTicks,
                0);
        }

        private async Task InterruptAsync(CancellationToken token)
        {
            Paused.SetResult();
            await Resume.Task.WaitAsync(token);
            throw new IOException("Participant stopped at an install boundary.");
        }
    }
}
