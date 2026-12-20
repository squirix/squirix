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
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Transport.Wire;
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
        var change = Move(80, Left, C);
        var identity = RangeHandoffProof.Identity(Cluster, change);
        var events = new List<RangeGeometryEvent>();
        var plan = new GeometryPlan(identity.Attempt, GeometryAction.Move, Span(Left), null, Span(change.Successors[0]), null, 1, 1);
        var catalog = Create();
        var original = new RecoveryCache(-1);
        var interrupted = new RecoveryCache(cut);
        var survivor = new RecoveryCache(-1);
        await source.OpenRecoveryGroupAsync(Left, sourceDisk, token);
        await target.OpenRecoveryGroupAsync(Right, sealingDisk, token);
        var sender = Participant(A, original);
        var recipient = Participant(C, interrupted);
        var initial = await sender.RestoreAsync(source.LeaderLog, source.Index, token);
        var cold = await recipient.RestoreAsync(target.LeaderLog, target.Index, token);
        Recovered(initial!, source);
        Recovered(cold!, target);

        string[] names = ["abc", FindOther()];
        foreach (var name in names)
            await source.WriteRecoveryValueAsync(name, original, token);
        string removed = FindOther("removed");
        var compare = await source.ConditionalThenDeleteAsync(removed, original, cut < 1, token);
        var before = await sender.RestoreAsync(source.LeaderLog, source.Index, token);
        _ = await Assert.That(before!.Image.Receipts.Length).IsEqualTo(5);
        Decide(new(RangeCatalogAction.Reserve, catalog.Revision, change), GeometryStep.Reserve);
        var reserved = catalog;
        var freeze = await AppendAsync(source, sender, RangeHandoffProgress.ParticipantStep(catalog, identity, null, null));
        Observed(GeometryStep.Fence, freeze);
        RangeTransferManifest manifest;
        await using (var export = await sender.ExportAsync(freeze, token))
        {
            manifest = await RangeTransferChunks.SendAsync(freeze, export, export.Length, async (sequence, data, digest, _) =>
            {
                var chunk = new RangeTransferRecord(identity, default, RangeTransferStep.Chunk, freeze.Position, sequence, digest, data);
                await AppendAsync(target, recipient, chunk);
            }, token);
        }

        var seal = await AppendAsync(target, recipient, new RangeTransferRecord(identity, default, RangeTransferStep.Seal,
            freeze.Position, manifest.Count, manifest.Digest));
        Observed(GeometryStep.Seal, seal);
        var commit = RangeHandoffProgress.CatalogStep(catalog, identity, freeze, seal, manifest);
        Decide(commit, GeometryStep.Decide);
        var candidate = Participant(C, survivor);
        var recovered = await candidate.RestoreAsync(target.RecoveryCandidate, seal.Position.Index, token);
        _ = await Assert.That(recovered!.ForkReplay().Latest(identity.Attempt)).IsEqualTo(seal);
        var activation = RangeHandoffProgress.ParticipantStep(catalog, identity, freeze, seal);
        if (cut >= 0)
        {
            var held = await recipient.RestoreAsync(target.LeaderLog, seal.Position.Index, token);
            activation = activation with { Position = new(target.Index + 1, target.Term) };
            _ = await Assert.That(recipient.Authorizes(activation)).IsTrue();
            await target.CommitRecoveryIntentAsync(activation, token);
            var apply = recipient.ApplyAsync(activation, token).AsTask();
            try
            {
                if (await Task.WhenAny(apply, interrupted.Paused.Task).WaitAsync(token) == apply)
                    throw new InvalidDataException("Activation did not reach the requested interruption.", apply.Exception);
                _ = await Assert.That(interrupted.Values.Count).IsEqualTo(cut);
                _ = await Assert.That(recipient.Capture(target.Index).IsEmpty).IsTrue();
                _ = await Assert.That(recipient.Capture(seal.Position.Index).IsEmpty).IsTrue();
                _ = await Assert.That((await target.LeaderLog.GetStatusAsync(token)).LastAppliedIndex).IsEqualTo(seal.Position.Index);
                foreach (var name in names)
                    _ = await Assert.That(held!.Covers(Cluster, seal.Position.Index, 1, seal.Position.Term, "cache", name)).IsFalse();
                _ = await Assert.That(held!.Covers(Cluster, seal.Position.Index, 1, seal.Position.Term, "cache", removed)).IsFalse();
            }
            finally
            {
                interrupted.Resume.TrySetResult();
            }

            _ = await Assert.That(async () => await apply).Throws<IOException>();
            var committed = await target.RecoveryCandidate.ReadEntriesAsync(activation.Position.Index, 1, token);
            _ = await Assert.That(committed.CommitIndex).IsEqualTo(activation.Position.Index);
            recovered = await candidate.ApplyAsync(RangeTransferRecord.Decode(committed.Entries[0].PayloadSpan), token);
            _ = await target.RecoveryCandidate.AdvanceAppliedAsync(activation.Position.Index, token);
            _ = await Assert.That(recovered.ForkReplay().Pins(activation.Position.Index)).IsTrue();
            activation = recovered.ForkReplay().Latest(identity.Attempt)!;
            Observed(GeometryStep.Activate, activation);
        }

        await target.IsolateAsync(token);
        await target.LeaderLog.DisposeAsync();
        sealingDisk.Dispose();
        _ = await Assert.That(Directory.Exists(sealingDisk)).IsFalse();
        _ = await Assert.That((await target.RecoveryCandidate.AdvanceAppliedAsync(target.Index, token)).Success).IsTrue();
        await target.ReplaceAsync(token);
        _ = await Assert.That(target.Term).IsGreaterThan(seal.Position.Term);
        var elected = await candidate.RestoreAsync(target.LeaderLog, target.Index, token);
        Recovered(elected!, target);
        if (cut < 0)
        {
            _ = await Assert.That(elected!.ForkReplay().Latest(identity.Attempt)).IsEqualTo(seal);
            activation = await AppendAsync(target, candidate, activation);
            Observed(GeometryStep.Activate, activation);
        }

        _ = await Assert.That(survivor.Values.Count).IsEqualTo(2);
        foreach (var name in names)
        {
            var installed = survivor.Values[new CacheKey("cache", name)];
            _ = await Assert.That(installed.ReplicaOrigin).IsEqualTo(new ReplicaEntryOrigin(C, activation.Position.Index));
            _ = await Assert.That(installed.Version).IsEqualTo(original.Values[new CacheKey("cache", name)].Version);
        }

        Decide(RangeHandoffProgress.CatalogStep(catalog, identity, freeze, activation, null), GeometryStep.Publish);
        var publish = await AppendAsync(target, candidate, RangeHandoffProgress.ParticipantStep(catalog, identity, freeze, activation));
        var retire = await AppendAsync(source, sender, RangeHandoffProgress.ParticipantStep(catalog, identity, freeze, publish));
        Observed(GeometryStep.Release, retire);
        Decide(RangeHandoffProgress.CatalogStep(catalog, identity, retire, publish, null), GeometryStep.Finish);

        var log = target.LeaderLog;
        log.BindRangeCapture(Cluster, candidate.Capture);
        _ = await Assert.That(await log.CompactThroughAsync(target.Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        var terminal = catalog;
        catalog = reserved;
        _ = await Assert.That(async () => await Participant(C, survivor).RestoreAsync(log, target.Index, token)).Throws<ReplicaUnseededException>();
        catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(terminal));
        var restored = await Participant(C, survivor).RestoreAsync(log, target.Index, token);
        _ = await Assert.That(restored!.Image.Imports.Length).IsEqualTo(5);
        _ = await Assert.That(restored.Image.Receipts.Length).IsEqualTo(5);
        // Retry at the elected target using the actual operation ID and committed fingerprint.
        // A missing value does not mean the earlier conditional update may run again.
        var request = Retry(compare.OperationFingerprint.ToArray());
        var now = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_500);
        _ = await Assert.That(restored.Covers(Cluster, target.Index, 1, target.Term, "cache", removed)).IsTrue();
        _ = await Assert.That(request.LookupRange(restored.Image, now, out var saved)).IsEqualTo(GroupIdempotencyLookup.Found);
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(saved.OutcomePayload)).IsTrue();
        _ = await Assert.That(Retry([1]).LookupRange(restored.Image, now, out _)).IsEqualTo(GroupIdempotencyLookup.Mismatch);
        _ = await Assert.That(survivor.GetEntryRaw(new CacheKey("cache", removed), token)).IsNull();
        _ = await Assert.That(survivor.Values.Count).IsEqualTo(2);

        ReplicaCommitRequestBase Retry(byte[] fingerprint) =>
            new ReplicaStateCommitRequest<byte[]>(("cache", compare.OperationId, removed), fingerprint, static value => value,
                static (_, _, _, _) => throw new InvalidOperationException("A duplicate must not prepare a fresh write."));

        for (int i = 0; i < names.Length; i++)
        {
            _ = await Assert.That(restored.Covers(Cluster, target.Index, 1, target.Term, "cache", names[i])).IsTrue();
            _ = await Assert.That(restored.Image.Receipts[i].OperationId).IsEqualTo(before.Image.Receipts[i].OperationId);
        }

        foreach (var stale in new[] { commit, new RangeCatalogCommand(RangeCatalogAction.Abort, catalog.Revision, change) })
        {
            var unchanged = RangeDecisionLedger.Apply(catalog, stale with { ExpectedRevision = catalog.Revision }, catalog.Revision + 1, 2);
            _ = await Assert.That(unchanged.Revision).IsEqualTo(catalog.Revision);
        }

        string fault = cut == -1 ? "lost-sealing-disk" : $"interrupted-after-{cut}";
        var expected = new RangeTraceManifest(Cluster, Id(150 + cut), "range-recovery", 14, fault);
        GeometrySpan[] initialMap = [Span(Left), Span(Right)];
        var frames = events.ConvertAll(e => new RangeTraceFrame<RangeGeometryEvent>(1, Cluster, expected.Run, expected.Revision,
            (int)e.Sequence, identity.Attempt, manifest.Digest, e.Step == GeometryStep.Recover && e.Group == C && e.Term == target.Term ? fault : null, e));
        _ = await Assert.That(RangeTraceReplay.Check(expected, frames, new RangeGeometryTrace(initialMap).Observe)).IsNull();
        _ = await Assert.That(RangeGeometryTrace.Replay(initialMap, events, expected.Count, true)).IsTrue();
        int at = frames.FindIndex(e => e.Event.Step == GeometryStep.Activate);
        frames[at] = frames[at] with { Event = frames[at].Event with { Recoverable = false } };
        _ = await Assert.That(RangeTraceReplay.Check(expected, frames, new RangeGeometryTrace(initialMap).Observe)?.Position).IsEqualTo((long)at + 1);

        static GeometrySpan Span(RangeRoute route) => new(route.Id, route.Start, route.End, route.Owner, route.Epoch);

        RangeParticipant Participant(Guid group, RecoveryCache cache) =>
            new(Cluster, group, () => catalog, cache.Payload, static (_, _) => Task.CompletedTask);

        void Recovered(RangeServingPrefix state, Group group)
        {
            var image = state.Image;
            events.Add(new(events.Count + 1, GeometryStep.Crash, image.Group, image.Configuration));
            events.Add(new(events.Count + 1, GeometryStep.Recover, image.Group, image.Configuration, Term: group.Term,
                Applied: image.Applied.Index, Recoverable: group.Authorized && image.Applied.Index == group.Index && image.Applied.Term == group.Term));
        }

        void Observed(GeometryStep step, RangeTransferRecord record) =>
            events.Add(new(events.Count + 1, step, record.Group,
                record.Group == A ? record.Identity.SourceConfiguration : record.Identity.TargetConfiguration, plan,
                Term: record.Position.Term, Applied: record.Position.Index, Recoverable: record.Identity == identity && record.Freeze == freeze.Position));

        void Decide(RangeCatalogCommand command, GeometryStep step)
        {
            var next = RangeDecisionLedger.Apply(catalog, command, catalog.Revision + 1, 1);
            if (next.Revision != catalog.Revision + 1)
                throw new InvalidDataException("The catalog refused an expected transition.");
            catalog = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
            events.Add(new(events.Count + 1, step, RangeGeometryTrace.Catalog, 1, plan, Term: 1, Applied: catalog.Revision));
        }

        async Task<RangeTransferRecord> AppendAsync(Group group, RangeParticipant participant, RangeTransferRecord command)
        {
            var position = new HandoffLogPosition(group.Index + 1, group.Term);
            var record = command with
            {
                Position = position,
                Freeze = command.Step == RangeTransferStep.Freeze ? position : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? position : command.Seal,
            };
            _ = await Assert.That(participant.Authorizes(record)).IsTrue();
            await group.CommitRecoveryIntentAsync(record, token);
            var state = await participant.ApplyAsync(record, token);
            _ = await Assert.That((await group.LeaderLog.AdvanceAppliedAsync(position.Index, token)).Success).IsTrue();
            if (record.Step is RangeTransferStep.Activate or RangeTransferStep.Seal)
                _ = await Assert.That(state.ForkReplay().Pins(position.Index)).IsTrue();
            return state.ForkReplay().Latest(identity.Attempt)!;
        }

        static string FindOther(string prefix = "key")
        {
            for (int i = 0; i < 128; i++)
            {
                string key = $"{prefix}-{i}";
                if (RangePartitioner.Hash(key) < Left.End)
                    return key;
            }
            throw new InvalidDataException("Missing second left-hand key.");
        }
    }

    private sealed partial class Group
    {
        internal IFollowerLog RecoveryCandidate => _logs[1];

        internal async Task OpenRecoveryGroupAsync(RangeRoute initial, string leaderRoot, CancellationToken token)
        {
            await _logs[0].DisposeAsync();
            _logs[0] = NewLog();
            foreach (var log in _logs)
                await log.OpenSeededAsync(token);
            var voting = new ReplicaVotingConfiguration(3, 7, 7);
            await CommitAsync(ReplicaVotingRecordCodec.Encode(new ReplicaVotingRecord(1, 1, [.. Members], in voting)), token);
            var image = new RangeGroupImage(Cluster, _id, 1, new(1, 1), [initial], [new(initial.Start, initial.End, -1)], [], [])
            {
                Grants = [new("cache", 1, 20, 10, 10, 0, [])],
            };
            foreach (IFollowerLog log in _logs)
            {
                log.BindRangeCapture(Cluster, _ => image.Pack());
                _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }
            await _logs[0].DisposeAsync();
            _logs[0] = NewLog();
            await _logs[0].OpenAsync(token);
            await ElectAsync(token);

            FollowerLog NewLog() => new(leaderRoot, Key, GroupComposition.Create(Key), NullLogger<FollowerLog>.Instance,
                new FollowerLogOptions { LocalNodeId = Members[0], TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System }, Cluster);
        }

        internal async Task WriteRecoveryValueAsync(string key, RecoveryCache cache, CancellationToken token)
        {
            if (!Authorized || _id != A || RangePartitioner.Hash(key) >= Left.End)
                throw new InvalidDataException("A recovery value requires the current source.");
            var value = new NodeCacheEntry<StoredValue>(StoredValue.FromText(key), (long)Index + 1, null);
            var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000 + (long)Index);
            var operation = Guid.CreateVersion7(time).ToString("N");
            var record = new ReplicaLogRecord(Index + 1, Term, operation, "cache", ReplicaOperationFingerprints.Set(operation, "cache", key, value),
                GroupRecordKinds.UserMutation, "cache", System.Text.Encoding.UTF8.GetBytes(key), ReplicaMutationKinds.Set,
                ReplicaCacheApplier.EncodeEntry(value), ReplicaOutcomeCodec.Applied, 0, time.UtcTicks, 0);
            await CommitAsync(new RangeMutationCodec(Cluster, Left, 1).Encode(record), token);
            await cache.SetEntryAsync(operation, new CacheKey("cache", key), value.WithReplicaOrigin(new ReplicaEntryOrigin(A, Index)), null, (true, null), token);
        }

        // X13/X22. Use the supported compare-update operation. Count the applied effect independently
        // of the returned flag, then remove the key so replaying a write cannot go unnoticed.
        internal async Task<ReplicaLogRecord> ConditionalThenDeleteAsync(string name, RecoveryCache cache, bool loseReply, CancellationToken token)
        {
            await WriteRecoveryValueAsync(name, cache, token);
            var key = new CacheKey("cache", name);
            var current = cache.Values[key];
            var requested = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(42))
            {
                ExpectedVersion = new ReplicaEntryVersion(current.CurrentVersion),
            };
            var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000 + (long)Index);
            var operation = Guid.CreateVersion7(time).ToString("N");
            var decision = ReplicaMutationDecisions.DecideReplaceEntry(current, requested, time.UtcDateTime);
            var encoded = new byte[decision.Entry!.EncodedLength];
            _ = decision.Entry.WriteTo(encoded);
            var cas = new ReplicaLogRecord(Index + 1, Term, operation, "cache",
                ReplicaOperationFingerprints.ReplaceEntry(operation, "cache", name, requested),
                GroupRecordKinds.UserMutation, "cache", System.Text.Encoding.UTF8.GetBytes(name), ReplicaMutationKinds.Update,
                encoded, decision.Outcome, decision.ExpiresUtcTicks, time.UtcTicks, 0);
            var codec = new RangeMutationCodec(Cluster, Left, 1);
            await CommitAsync(codec.Encode(cas), token);
            if (!loseReply)
                _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(cas.OutcomePayload)).IsTrue();

            var read = await RecoveryCandidate.ReadEntriesAsync(Index, 1, token);
            _ = await Assert.That(read.CommitIndex).IsEqualTo(Index);
            var actual = RangeMutationCodec.Read(read.Entries[0].Payload, new(Index, Term), out var authority);
            _ = await Assert.That(authority).IsEqualTo(codec);
            _ = ReplicaCacheApplier.Resolve(in actual, out var updated, out _);
            cache.Values[key] = updated!.WithReplicaOrigin(new ReplicaEntryOrigin(A, Index));
            _ = await Assert.That(cache.GetEntryRaw(key, token)!.Value.Integer).IsEqualTo(42L);
            _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(ReplicaMutationDecisions.DecideReplaceEntry(
                cache.Values[key], requested, time.UtcDateTime).Outcome)).IsFalse();

            time = time.AddMilliseconds(1);
            var removeId = Guid.CreateVersion7(time).ToString("N");
            var deletion = ReplicaMutationDecisions.DecideRemove(cache.Values[key], time.UtcDateTime);
            var remove = new ReplicaLogRecord(Index + 1, Term, removeId, "cache", ReplicaOperationFingerprints.Remove(removeId, "cache", name),
                GroupRecordKinds.UserMutation, "cache", cas.KeyPayload, ReplicaMutationKinds.Remove, default, deletion.Outcome, 0, time.UtcTicks, 0);
            await CommitAsync(codec.Encode(remove), token);
            cache.Delete(key, token);
            return cas;
        }

        internal async Task CommitRecoveryIntentAsync(RangeTransferRecord command, CancellationToken token)
        {
            if (!Authorized || command.Group != _id || command.Position != new HandoffLogPosition(Index + 1, Term))
                throw new InvalidDataException("Unexpected recovery intent.");
            var entry = new FollowerLogEntry(Index + 1, Term, command.Encode());
            var append = new FollowerLogAppendRequest(Members[_leader], Term, Index, _lastTerm, Index, new[] { entry });
            for (int i = _leader; i < _logs.Length; i++)
            {
                if (!(await _logs[i].AppendAsync(append, token)).Success)
                    throw new InvalidDataException("A recovery intent failed to replicate.");
            }

            for (int i = _leader; i < _logs.Length; i++)
            {
                if (!(await _logs[i].AdvanceCommitAsync(entry.LogIndex, token)).Success)
                    throw new InvalidDataException("Failed to commit a replicated recovery intent.");
            }

            Index = entry.LogIndex;
            _lastTerm = Term;
        }

    }

    private sealed class RecoveryCache : IReplicaCacheMutations<StoredValue>, ICacheRawReader<StoredValue>
    {
        private readonly NodeCache<SlotValue> _index = new(TimeProvider.System, null, (null, true));
        private readonly int _cut;

        internal RecoveryCache(int cut)
        {
            _cut = cut;
            Payload = new RangeTransferPayload(_index.Inventory, this, this);
        }

        internal RangeTransferPayload Payload { get; }

        internal Dictionary<CacheKey, NodeCacheEntry<StoredValue>> Values { get; } = [];

        internal TaskCompletionSource Paused { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource Resume { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public NodeCacheEntry<StoredValue>? GetEntryRaw(CacheKey key, CancellationToken cancellationToken) => Values.GetValueOrDefault(key);

        internal void Delete(CacheKey key, CancellationToken token)
        {
            if (!_index.Remove(new SlotKey(key.Namespace, key.Key), token) || !Values.Remove(key))
                throw new InvalidOperationException("Expected a live key for the committed deletion.");
        }

        public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, bool replicaApply, CancellationToken cancellationToken,
            object? scope = null, ReplicaEntryOrigin retiredThrough = default)
        {
            var origin = Values[cacheKey].ReplicaOrigin;
            return ValueTask.FromResult(origin.Group == retiredThrough.Group && origin.Index <= retiredThrough.Index && Values.Remove(cacheKey));
        }

        public async ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<StoredValue> entry, int? encodedLength,
            (bool ReplicaApply, object? Scope) mutation, CancellationToken cancellationToken)
        {
            if (_cut == 0)
                await InterruptAsync(cancellationToken);
            Values.Add(cacheKey, entry);
            _index.Set(new SlotKey(cacheKey.Namespace, cacheKey.Key), new SlotEntry<SlotValue>(SlotValue.FromText(cacheKey.Key)), cancellationToken);
            if (Values.Count == _cut)
                await InterruptAsync(cancellationToken);
        }

        private async Task InterruptAsync(CancellationToken token)
        {
            Paused.SetResult();
            await Resume.Task.WaitAsync(token);
            throw new IOException("Participant stopped at an install boundary.");
        }
    }
}
