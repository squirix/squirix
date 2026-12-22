using System;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.ProtocolModel;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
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

public sealed partial class RangeServingResponseTests
{
    /// <summary>X04/X05/X14/X19/X21. Retain the old read replies across WAL replacement, a real cutover and source compaction.</summary>
    /// <param name="hit">Whether the source had a value before the fence.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task ReadAndBatchCrossDurableCutover(bool hit, CancellationToken token)
    {
        using var root = new TempDirectory("range-response-cutover");
        var trace = new RangeResponseTrace();
        const string stationary = "anchor";
        var first = RangePartitioner.Hash(Key);
        var second = RangePartitioner.Hash(stationary);
        var split = Math.Max(first, second);
        var left = Parent with { End = split };
        var right = Parent with { Id = Guid.NewGuid(), Start = split };
        var moving = first < second ? left : right;
        // Both routes start on the same group, but an atomic operation needs one range.
        var companion = FindCompanion(moving);
        var successor = moving with { Id = Guid.NewGuid(), Owner = Target, Epoch = 2 };
        var change = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), 1, 1, [moving], [successor]);
        var identity = RangeHandoffProof.Identity(Cluster, change);
        var state = ResponseCatalog(left, right);
        var mirror = state;
        await using var source = new ResponseLog(root, Source, () => mirror, trace);
        await using var target = new ResponseLog(root, Target, () => state, trace);
        await source.OpenAsync([left, right], token);
        await target.OpenAsync([], token);
        _ = await Assert.That(trace.Serve(Cache, Key, Source, 1)).IsTrue();
        _ = await Assert.That(trace.Serve(Cache, stationary, Source, 1)).IsTrue();
        _ = await Assert.That(trace.Serve(Cache, companion, Source, 1)).IsTrue();
        await source.ApplySetAsync(source.Set(stationary, 9), 1, 0, token);
        await source.ApplySetAsync(source.Set(companion, 10), 2, 0, token);
        if (hit)
            await source.ApplySetAsync(source.Set(Key, 11), 3, 0, token);
        Decide(new(RangeCatalogAction.Reserve, state.Revision, change));
        var stale = state;
        var crossRange = source.Atomic(stationary, hit ? 2 : 1);
        _ = await Assert.That(() => source.Participant.PrepareMutation(crossRange)).Throws<ServerCallException>();
        var atomic = source.Atomic(companion, hit ? 2 : 1);
        _ = source.Participant.PrepareMutation(atomic);
        _ = await Assert.That(trace.InvokeRead(Cache, Key, "held", 4)).IsTrue();
        _ = await Assert.That(trace.InvokeRead(Cache, Key, "delayed", 4)).IsTrue();
        var rounds = new ReplicaReadIndexRound(source.Term, 3, 0);
        var confirmed = rounds.ConfirmAsync(source.Index, static i => i, static _ => { }, token);
        var reply = await source.HeartbeatAsync(token);
        rounds.Observe(rounds.Ticket(), 1, reply);
        var index = await confirmed;
        var held = Write(Source, source.Term, 1, 5, index, "held", null);
        var delayed = held with { Operation = "delayed" };
        var prior = source.Lookup(Key, token);
        _ = await Assert.That(prior).IsEqualTo(hit ? "11" : null);
        var linearized = trace.Read(delayed, Voters[0], Votes(delayed), index, prior);
        var warm = rounds.ConfirmAsync(index, static i => i, static _ => { }, token);
        var ticket = rounds.Ticket();
        var late = await source.HeartbeatAsync(token);

        var displaced = source.Set(Key, 12);
        var pending = await source.AppendUncommittedAsync(displaced, token);
        await source.ElectAsync(1, token);
        _ = await Assert.That(source.Index).IsEqualTo(displaced.LogIndex);
        _ = await Assert.That(source.Lookup(Key, token)).IsEqualTo(prior);
        var freeze = await source.TransferAsync(RangeHandoffProgress.ParticipantStep(state, identity, null, null), token);
        _ = await Assert.That(trace.Fence(Cache, Key, Source, 1)).IsTrue();
        await source.ElectAsync(2, token);
        _ = await Assert.That(trace.Acknowledge(pending)).IsFalse();
        _ = await Assert.That(source.Prefix.Image.Receipts.Length).IsEqualTo(hit ? 3 : 2);
        _ = await Assert.That(source.Lookup(Key, token)).IsEqualTo(prior);
        var start = source.Index;
        var retry = atomic with { Term = source.Term, LogIndex = start + 1 };
        _ = await Assert.That(() => source.Participant.PrepareMutation(retry)).Throws<ServerCallException>();
        _ = await Assert.That(source.Lookup(companion, token)).IsEqualTo("10");
        _ = await Assert.That(source.Lookup(stationary, token)).IsEqualTo("9");
        _ = await Assert.That(source.Lookup(Key, token)).IsEqualTo(prior);
        var blocked = source.Set(Key, 14);
        _ = await Assert.That(() => source.Participant.PrepareMutation(blocked)).Throws<ServerCallException>();
        var denied = Write(Source, source.Term, 1, 6, blocked.LogIndex, blocked.OperationId, "14");
        _ = await Assert.That(trace.Apply(denied, Voters[2], Votes(denied))).IsFalse();
        var allowed = await source.ApplySetAsync(source.Set(stationary, 15), 7, 1, token);
        _ = await Assert.That(source.Index).IsEqualTo(start + 1);
        _ = await Assert.That(source.Lookup(stationary, token)).IsEqualTo("15");
        _ = await Assert.That(trace.Acknowledge(allowed with { Ordinal = 0 })).IsFalse();
        _ = await Assert.That(trace.Acknowledge(denied)).IsFalse();

        await using var export = await source.Participant.ExportAsync(freeze, token);
        var manifest = await RangeTransferChunks.SendAsync(freeze, export, export.Length, async (sequence, data, digest, ct) =>
        {
            await target.TransferAsync(new(identity, default, RangeTransferStep.Chunk, freeze.Position, sequence, digest, data), ct);
        }, token);
        var seal = await target.TransferAsync(new(identity, default, RangeTransferStep.Seal, freeze.Position, manifest.Count, manifest.Digest), token);
        Decide(RangeHandoffProgress.CatalogStep(state, identity, freeze, seal, manifest));
        var activation = await target.TransferAsync(RangeHandoffProgress.ParticipantStep(state, identity, freeze, seal), token);
        _ = await Assert.That(Covers(target.Prefix, Key)).IsFalse();
        _ = await Assert.That(target.Lookup(Key, token)).IsEqualTo(prior);
        Decide(RangeHandoffProgress.CatalogStep(state, identity, freeze, activation, null));
        var publication = await target.TransferAsync(RangeHandoffProgress.ParticipantStep(state, identity, freeze, activation), token);
        _ = await Assert.That(Covers(target.Prefix, Key)).IsTrue();
        _ = await Assert.That(trace.Serve(Cache, Key, Target, successor.Epoch)).IsTrue();
        var overwrite = await target.ApplySetAsync(target.Set(Key, 17), 8, 0, token);
        _ = await Assert.That(trace.InvokeRead(Cache, Key, "fresh", overwrite.Sequence + 1)).IsTrue();
        var fresh = rounds.ConfirmAsync(source.Index, static i => i, static _ => { }, token);
        var retire = await source.TransferAsync(RangeHandoffProgress.ParticipantStep(state, identity, freeze, publication), token);
        Decide(RangeHandoffProgress.CatalogStep(state, identity, retire, publication, null));
        await source.CompactAsync(token);
        await source.ElectAsync(0, token);
        mirror = stale;
        _ = await Assert.That(mirror.Revision).IsLessThan(state.Revision);
        _ = await Assert.That(mirror.Ranges!.Routes.AsSpan().Contains(moving)).IsTrue();
        _ = await Assert.That(target.Lookup(companion, token)).IsEqualTo("10");
        _ = await Assert.That(source.Lookup(companion, token)).IsNull();
        _ = await Assert.That(source.Lookup(Key, token)).IsNull();
        _ = await Assert.That(source.Prefix.Covers(Cluster, index, 1, held.Term, Cache, Key)).IsFalse();
        _ = await Assert.That(Covers(source.Prefix, Key)).IsFalse();
        _ = await Assert.That(Covers(source.Prefix, stationary)).IsTrue();
        _ = await Assert.That(() => source.Participant.PrepareMutation(source.Set(Key, 99))).Throws<ServerCallException>();
        _ = await Assert.That(trace.Read(held, Voters[0], Votes(held), source.Index, prior)).IsFalse();
        _ = await Assert.That(linearized).IsTrue();
        rounds.Close();
        rounds.Observe(ticket, 1, late);
        _ = await Assert.That(async () => await warm).Throws<ServerCallException>();
        _ = await Assert.That(async () => await fresh).Throws<ServerCallException>();
        var current = new ReplicaReadIndexRound(target.Term, 3, 0);
        var read = current.ConfirmAsync(target.Index, static i => i, static _ => { }, token);
        var now = await target.HeartbeatAsync(token);
        current.Observe(current.Ticket(), 1, now);
        var observed = Write(Target, target.Term, 2, overwrite.Sequence + 2, await read, "fresh", null);
        _ = await Assert.That(trace.Read(observed, Voters[0], Votes(observed), target.Index, null)).IsFalse();
        _ = await Assert.That(trace.Read(observed, Voters[0], Votes(observed), target.Index, target.Lookup(Key, token))).IsTrue();

        void Decide(RangeCatalogCommand command)
        {
            var next = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 1);
            if (next.Revision <= state.Revision)
                throw new InvalidDataException("Rejected catalog transition.");
            state = mirror = next;
        }
    }

    private static string FindCompanion(RangeRoute route)
    {
        for (var i = 0; i < 1024; i++)
        {
            var key = "companion-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture);
            var hash = RangePartitioner.Hash(key);
            if (route.Start <= hash && hash < route.End)
                return key;
        }

        throw new InvalidOperationException("Expected a second key in the moving range.");
    }

    private static CatalogCheckpoint ResponseCatalog(RangeRoute left, RangeRoute right)
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("a"), Node("b"), Node("c")]);
        var membership = new CatalogMembership(Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, rangeFormat: true);
        var groups = new CatalogGroupDirectory([Placement(Source, 2), Placement(Target, 4)], membership, 10);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 2), [], [], []);
        return new CatalogCheckpoint(Cluster, 10, membership) { Groups = groups, Ranges = new RangeCatalogState(10, [left, right], metadata) };

        static CatalogGroupPlacement Placement(Guid group, ulong index)
        {
            var plan = new CatalogGroupPlan(Guid.NewGuid(), group, "a", ["a", "b", "c"]);
            return new(plan, index, new CatalogGroupProof(group, plan.OperationId, 2, 2, 1), index + 1);
        }

        static CatalogNodeIdentity Node(string name) =>
            new(name, Guid.NewGuid(), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
    }

    // Three durable voters share a materialized cache in this fixture. Deliveries and leader selection are controlled.
    private sealed class ResponseLog : IAsyncDisposable, IReplicaCacheMutations<StoredValue>
    {
        private static readonly string[] Members = ["a", "b", "c"];
        private readonly Guid _group;
        private readonly FollowerLog[] _logs = new FollowerLog[3];
        private readonly RangeResponseTrace _trace;
        private readonly ICacheRawReader<StoredValue> _raw;
        private readonly RequestCacheAdapter<StoredValue> _cache;
        private readonly FollowerLogAppendResult[] _responses = new FollowerLogAppendResult[3];
        private int _leader;
        private ulong _previousTerm;
        private string Name => _group.ToString("N");

        internal ResponseLog(string root, Guid group, Func<CatalogCheckpoint> catalog, RangeResponseTrace trace)
        {
            _group = group;
            _trace = trace;
            for (int i = 0; i < Members.Length; i++)
            {
                _logs[i] = new FollowerLog(Path.Combine(root, Members[i]), Name, GroupComposition.Create(Name),
                    NullLogger<FollowerLog>.Instance, new FollowerLogOptions
                    {
                        LocalNodeId = Members[i],
                        TimeProvider = TimeProvider.System,
                        ShutdownTimeProvider = TimeProvider.System,
                    }, Cluster);
            }

            var inventory = new NodeCache<SlotValue>(TimeProvider.System, null, (null, true), expiry: DeadlineAuthority.CommittedRecords);
            var physical = new AcorinCacheAdapter<StoredValue>(inventory, TimeProvider.System);
            _raw = physical;
            _cache = new RequestCacheAdapter<StoredValue>(physical);
            Participant = new RangeParticipant(Cluster, group, catalog, new RangeTransferPayload(inventory.Inventory, physical, this),
                static (_, _) => Task.CompletedTask);
        }

        internal RangeParticipant Participant { get; }

        internal RangeServingPrefix Prefix { get; private set; } = null!;

        internal ulong Index { get; private set; }

        internal ulong Term { get; private set; } = 1;

        public ValueTask SetEntryAsync(string operationId, CacheKey cacheKey, NodeCacheEntry<StoredValue> entry, int? encodedLength,
            (bool ReplicaApply, object? Scope) mutation, CancellationToken cancellationToken) =>
            _cache.SetEntryAsync(operationId, cacheKey, entry, encodedLength, cancellationToken);

        public ValueTask<bool> RemoveAsync(string operationId, CacheKey cacheKey, bool replicaApply, CancellationToken cancellationToken,
            object? scope = null, ReplicaEntryOrigin retiredThrough = default)
        {
            var origin = _raw.GetEntryRaw(cacheKey, cancellationToken)?.ReplicaOrigin;
            return origin is { } current && current.Group == retiredThrough.Group && current.Index <= retiredThrough.Index
                ? _cache.RemoveAsync(operationId, cacheKey, cancellationToken)
                : ValueTask.FromResult(false);
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var log in _logs)
                await log.DisposeAsync();
        }

        internal async Task OpenAsync(RangeRoute[] routes, CancellationToken token)
        {
            foreach (var log in _logs)
                await log.OpenSeededAsync(token);
            var voting = new ReplicaVotingConfiguration(3, 7, 7);
            await CommitAsync(ReplicaVotingRecordCodec.Encode(new ReplicaVotingRecord(1, 1, [.. Members], in voting)), token);
            await AppliedAsync(token);
            var seed = Image(_group, new(1, 1), routes, []);
            foreach (IFollowerLog log in _logs)
            {
                log.BindRangeCapture(Cluster, _ => seed.Pack());
                _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }
            await ElectAsync(0, token);
        }

        internal async Task ElectAsync(int candidate, CancellationToken token)
        {
            var status = await _logs[candidate].GetStatusAsync(token);
            var ballot = new ElectionVoteRequest(Members[candidate], Term + 1, status.LastLogIndex, status.LastLogTerm);
            foreach (int i in new[] { candidate, (candidate + 1) % Members.Length })
                _ = await Assert.That((await _logs[i].RequestVoteAsync(ballot, token)).Granted).IsTrue();

            _leader = candidate;
            Term = ballot.Term;
            var noop = new ReplicaLogRecord(Index + 1, Term, ReplicaLeaderOperationId.Create(Term, Index + 1),
                ReplicaLeaderOperationId.OperationScope, ReplicaLeaderOperationId.Fingerprint(Name, Term),
                GroupRecordKinds.LeaderTerm, string.Empty, default, ReplicaLeaderOperationId.MutationKind, default,
                ReplicaOutcomeCodec.NotApplied, 0, DateTime.UnixEpoch.Ticks, 0);
            await CommitAsync(ReplicaLogCodec.Encode(in noop), token);
            Prefix = await Participant.RestoreAsync(_logs[_leader], Index, token) ?? throw new InvalidDataException("Missing prefix.");
            await AppliedAsync(token);
            _ = await Assert.That(_trace.Establish(_group, Term, 1, Voters[_leader], Voters)).IsTrue();
        }

        internal Task<FollowerLogAppendResult> HeartbeatAsync(CancellationToken token) =>
            _logs[1].AppendAsync(new FollowerLogAppendRequest(Members[_leader], Term, Index, _previousTerm, Index, default), token);

        internal async Task CompactAsync(CancellationToken token)
        {
            foreach (IFollowerLog log in _logs)
            {
                log.BindRangeCapture(Cluster, Participant.Capture);
                _ = await Assert.That(await log.CompactThroughAsync(Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }
        }

        internal string? Lookup(string key, CancellationToken token) =>
            _raw.GetEntryRaw(new CacheKey(Cache, key), token)?.Value.Integer.ToString(System.Globalization.CultureInfo.InvariantCulture);

        internal ReplicaLogRecord Set(string key, long number)
        {
            var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000 + (long)Index);
            var operation = Guid.CreateVersion7(time).ToString("N");
            var value = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(number), (long)Index + 1, null);
            return new ReplicaLogRecord(Index + 1, Term, operation, Cache, ReplicaOperationFingerprints.Set(operation, Cache, key, value),
                GroupRecordKinds.UserMutation, Cache, Encoding.UTF8.GetBytes(key), ReplicaMutationKinds.Set,
                ReplicaCacheApplier.EncodeEntry(value), ReplicaOutcomeCodec.Applied, 0, time.UtcTicks, 0);
        }

        internal ReplicaLogRecord Atomic(string member, int count)
        {
            var record = Set(member, 0);
            var keys = ReplicaAtomicRemove.ValidateKeys([member, Key]);
            var payload = ReplicaAtomicRemove.EncodeKeys(keys);
            return record with
            {
                RangeFramed = true,
                OperationFingerprint = ReplicaOperationFingerprints.RemoveMany(record.OperationId, Cache, keys, payload),
                MutationKind = ReplicaAtomicRemove.Kind,
                MutationPayload = payload,
                OutcomePayload = ReplicaAtomicRemove.EncodeRemoved(count),
            };
        }

        internal async Task<RangeResponseRound> AppendUncommittedAsync(ReplicaLogRecord record, CancellationToken token)
        {
            var entry = new FollowerLogEntry(record.LogIndex, Term, Participant.PrepareMutation(record));
            var request = new FollowerLogAppendRequest(Members[_leader], Term, Index, _previousTerm, Index, new[] { entry });
            var local = await _logs[_leader].AppendAsync(request, token);
            _ = await Assert.That(local.Success).IsTrue();
            _ = await Assert.That((await _logs[_leader].GetStatusAsync(token)).CommitIndex).IsLessThan(record.LogIndex);
            var item = Write(_group, Term, 1, 4, record.LogIndex, record.OperationId, "12");
            _ = await Assert.That(_trace.Apply(item, Voters[_leader], [new(item, Voters[_leader], local.CurrentTerm, local.Success)])).IsFalse();
            return item;
        }

        internal async Task<RangeResponseRound> ApplySetAsync(ReplicaLogRecord record, ulong sequence, int ordinal, CancellationToken token)
        {
            var entry = await CommitAsync(Participant.PrepareMutation(record), token);
            Prefix = await Participant.ApplyMutationAsync(entry, _cache, null, token);
            await AppliedAsync(token);
            var decoded = RangeMutationCodec.Read(entry.Payload, new(entry.LogIndex, entry.Term), out var authority);
            var key = Encoding.UTF8.GetString(decoded.KeyPayload.Span);
            var receipt = Prefix.Image.Receipts[^1];
            _ = await Assert.That(receipt.OperationId).IsEqualTo(decoded.OperationId);
            _ = await Assert.That(receipt.OutcomePayload.Span.SequenceEqual(decoded.OutcomePayload.Span)).IsTrue();
            var round = new RangeResponseRound(_group, entry.Term, 1, sequence, entry.LogIndex, ordinal, authority.Route.Epoch,
                Cache, key, receipt.OperationId, Lookup(key, token));
            var votes = new RangeResponseReply[_logs.Length];
            for (int i = 0; i < votes.Length; i++)
                votes[i] = new(round, Voters[i], _responses[i].CurrentTerm, _responses[i].Success);
            _ = await Assert.That(_trace.Apply(round, Voters[_leader], votes)).IsTrue();
            _ = await Assert.That(_trace.Acknowledge(round)).IsTrue();
            return round;
        }

        internal async Task<RangeTransferRecord> TransferAsync(RangeTransferRecord command, CancellationToken token)
        {
            var stamp = new HandoffLogPosition(Index + 1, Term);
            var record = command with
            {
                Position = stamp,
                Freeze = command.Step == RangeTransferStep.Freeze ? stamp : command.Freeze,
                Seal = command.Step == RangeTransferStep.Seal ? stamp : command.Seal,
            };
            _ = await Assert.That(Participant.Authorizes(record)).IsTrue();
            var entry = await CommitAsync(record.Encode(), token);
            Prefix = await Participant.ApplyAsync(RangeTransferRecord.Decode(entry.PayloadSpan), token);
            await AppliedAsync(token);
            return Prefix.ForkReplay().Latest(record.Identity.Attempt)!;
        }

        private async Task<FollowerLogEntry> CommitAsync(byte[] bytes, CancellationToken token)
        {
            var entry = new FollowerLogEntry(Index + 1, Term, bytes);
            var request = new FollowerLogAppendRequest(Members[_leader], Term, Index, _previousTerm, Index, new[] { entry });
            for (int i = 0; i < _logs.Length; i++)
            {
                _responses[i] = await _logs[i].AppendAsync(request, token);
                if (!_responses[i].Success || _responses[i].CurrentTerm != Term || _responses[i].LastLogIndex != entry.LogIndex)
                    throw new InvalidDataException($"Append failed at {entry.LogIndex}: {_responses[i].RefusalCode}.");
            }

            foreach (var log in _logs)
                _ = await Assert.That((await log.AdvanceCommitAsync(entry.LogIndex, token)).Success).IsTrue();
            Index = entry.LogIndex;
            _previousTerm = Term;
            return (await _logs[_leader].ReadEntriesAsync(Index, 1, token)).Entries[0];
        }

        private async Task AppliedAsync(CancellationToken token)
        {
            foreach (var log in _logs)
                _ = await Assert.That((await log.AdvanceAppliedAsync(Index, token)).Success).IsTrue();
        }
    }
}
