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
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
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
        await new CutoverScenario(hit, token).RunAsync(root);
    }

    private static string FindCompanion(in RangeRoute route)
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

    private static CatalogCheckpoint ResponseCatalog(in RangeRoute left, in RangeRoute right)
    {
        var manifest = new GenesisManifest(1, Cluster, [Node("a"), Node("b"), Node("c")]);
        var membership = new CatalogMembership(Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var groups = new CatalogGroupDirectory([Placement(Source, 2), Placement(Target, 4)], membership, 10);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 2), [], [], []);
        return new CatalogCheckpoint(Cluster, 10, membership) { Groups = groups, Ranges = new RangeCatalogState(10, [left, right], metadata) };

        static CatalogGroupPlacement Placement(Guid group, ulong index)
        {
            var plan = new CatalogGroupPlan(Guid.NewGuid(), group, "a", ["a", "b", "c"]);
            return new CatalogGroupPlacement(plan, index, new CatalogGroupProof(group, plan.OperationId, 2, 2, 1), index + 1);
        }

        static CatalogNodeIdentity Node(string name)
        {
            return new CatalogNodeIdentity(name, Guid.NewGuid(), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
        }
    }

    private sealed class CutoverScenario
    {
        private const string Anchor = "anchor";
        private readonly bool _hit;
        private readonly CancellationToken _token;
        private readonly RangeResponseTrace _trace;
        private readonly RangeRoute _left;
        private readonly RangeRoute _right;
        private readonly RangeRoute _moving;
        private readonly string _companion;
        private readonly RangeRoute _successor;
        private readonly RangeChange _change;
        private readonly RangeTransferIdentity _identity;
        private CatalogCheckpoint _state;
        private CatalogCheckpoint _mirror;

        internal CutoverScenario(bool hit, CancellationToken token)
        {
            _hit = hit;
            _token = token;
            _trace = new RangeResponseTrace();
            var first = RangePartitioner.Hash(Key);
            var second = RangePartitioner.Hash(Anchor);
            var split = Math.Max(first, second);
            _left = Parent with { End = split };
            _right = Parent with { Id = Guid.NewGuid(), Start = split };
            _moving = first < second ? _left : _right;

            // Both routes start on the same group, but an atomic operation needs one range.
            _companion = FindCompanion(in _moving);
            _successor = _moving with { Id = Guid.NewGuid(), Owner = Target, Epoch = 2 };
            _change = new RangeChange(Guid.NewGuid(), Guid.NewGuid(), 1, 1, [_moving], [_successor]);
            _identity = RangeHandoffProof.Identity(Cluster, _change);
            _state = ResponseCatalog(in _left, in _right);
            _mirror = _state;
        }

        internal async Task RunAsync(string root)
        {
            await using var source = new ResponseLog(root, Source, () => _mirror, _trace);
            await using var target = new ResponseLog(root, Target, () => _state, _trace);
            await SeedAsync(source, target);
            var stale = _state;
            var crossRange = source.Atomic(Anchor, _hit ? 2 : 1);
            _ = NodeExceptionAssert.For<ServerCallException>().Throws((source, crossRange), static pair => pair.source.Participant.PrepareMutation(in pair.crossRange));
            var atomic = source.Atomic(_companion, _hit ? 2 : 1);
            _ = source.Participant.PrepareMutation(in atomic);
            _ = await Assert.That(_trace.InvokeRead(Cache, Key, "held", 4)).IsTrue();
            _ = await Assert.That(_trace.InvokeRead(Cache, Key, "delayed", 4)).IsTrue();
            var rounds = new ReplicaReadIndexRound(source.Term, 3, 0);
            var confirmed = rounds.ConfirmAsync(source.Index, static i => i, static _ => { }, _token);
            var reply = await source.HeartbeatAsync(_token);
            rounds.Observe(rounds.Ticket(), 1, in reply);
            var index = await confirmed;
            var held = Write(Source, source.Term, 1, 5, index, "held", null);
            var delayed = held with { Operation = "delayed" };
            var prior = source.Lookup(Key, _token);
            _ = await Assert.That(prior).IsEqualTo(_hit ? "11" : null);
            var linearized = _trace.Read(delayed, in Voters[0], Votes(delayed), index, prior);
            var warm = rounds.ConfirmAsync(index, static i => i, static _ => { }, _token);
            var ticket = rounds.Ticket();
            var late = await source.HeartbeatAsync(_token);
            var freeze = await FreezeAsync(source, atomic, prior);
            await using var export = await source.Participant.ExportAsync(freeze, _token);
            var (publication, overwrite) = await PublishAsync(target, export, freeze, prior);
            var fresh = rounds.ConfirmAsync(source.Index, static i => i, static _ => { }, _token);
            var retire = await source.TransferAsync(RangeHandoffProgress.ParticipantStep(_state, _identity, freeze, publication), _token);
            Decide(RangeHandoffProgress.CatalogStep(_state, _identity, retire, publication, null));
            await source.CompactAsync(_token);
            await source.ElectAsync(0, _token);
            _mirror = stale;
            await VerifyRetirementAsync(source, target, held, index, prior, linearized);
            rounds.Close();
            rounds.Observe(ticket, 1, in late);
            await ExpectRefusalAsync(warm);
            await ExpectRefusalAsync(fresh);
            await VerifyFreshAsync(target, overwrite);
        }

        private static async Task ExpectRefusalAsync(ValueTask<ulong> read)
        {
            try
            {
                _ = await read;
                Assert.Fail("A stale read must fail after the round closes.");
            }
            catch (ServerCallException error)
            {
                _ = await Assert.That(error).IsTypeOf<ServerCallException>();
            }
        }

        private async Task SeedAsync(ResponseLog source, ResponseLog target)
        {
            await source.OpenAsync([_left, _right], _token);
            await target.OpenAsync([], _token);
            _ = await Assert.That(_trace.Serve(Cache, Key, Source, 1)).IsTrue();
            _ = await Assert.That(_trace.Serve(Cache, Anchor, Source, 1)).IsTrue();
            _ = await Assert.That(_trace.Serve(Cache, _companion, Source, 1)).IsTrue();
            _ = await source.ApplySetAsync(source.Set(Anchor, 9), 1, 0, _token);
            _ = await source.ApplySetAsync(source.Set(_companion, 10), 2, 0, _token);
            if (_hit)
                _ = await source.ApplySetAsync(source.Set(Key, 11), 3, 0, _token);
            Decide(new RangeCatalogCommand(RangeCatalogAction.Reserve, _state.Revision, _change));
        }

        private async Task<RangeTransferRecord> FreezeAsync(ResponseLog source, ReplicaLogRecord atomic, string? prior)
        {
            var displaced = source.Set(Key, 12);
            var pending = await source.AppendUncommittedAsync(displaced, _token);
            await source.ElectAsync(1, _token);
            _ = await Assert.That(source.Index).IsEqualTo(displaced.LogIndex);
            _ = await Assert.That(source.Lookup(Key, _token)).IsEqualTo(prior);
            var freeze = await source.TransferAsync(RangeHandoffProgress.ParticipantStep(_state, _identity, null, null), _token);
            _ = await Assert.That(_trace.Fence(Cache, Key, Source, 1)).IsTrue();
            await source.ElectAsync(2, _token);
            _ = await Assert.That(_trace.Acknowledge(pending)).IsFalse();
            _ = await Assert.That(source.Prefix.Image.Receipts.Length).IsEqualTo(_hit ? 3 : 2);
            _ = await Assert.That(source.Lookup(Key, _token)).IsEqualTo(prior);
            var start = source.Index;
            var retry = atomic with { Term = source.Term, LogIndex = start + 1 };
            _ = NodeExceptionAssert.For<ServerCallException>().Throws((source, retry), static pair => pair.source.Participant.PrepareMutation(in pair.retry));
            _ = await Assert.That(source.Lookup(_companion, _token)).IsEqualTo("10");
            _ = await Assert.That(source.Lookup(Anchor, _token)).IsEqualTo("9");
            _ = await Assert.That(source.Lookup(Key, _token)).IsEqualTo(prior);
            var blocked = source.Set(Key, 14);
            _ = NodeExceptionAssert.For<ServerCallException>().Throws((source, blocked), static pair => pair.source.Participant.PrepareMutation(in pair.blocked));
            var denied = Write(Source, source.Term, 1, 6, blocked.LogIndex, blocked.OperationId, "14");
            _ = await Assert.That(_trace.Apply(denied, in Voters[2], Votes(denied))).IsFalse();
            var allowed = await source.ApplySetAsync(source.Set(Anchor, 15), 7, 1, _token);
            _ = await Assert.That(source.Index).IsEqualTo(start + 1);
            _ = await Assert.That(source.Lookup(Anchor, _token)).IsEqualTo("15");
            _ = await Assert.That(_trace.Acknowledge(allowed with { Ordinal = 0 })).IsFalse();
            _ = await Assert.That(_trace.Acknowledge(denied)).IsFalse();
            return freeze;
        }

        private async Task<(RangeTransferRecord Publication, RangeResponseRound Overwrite)> PublishAsync(
            ResponseLog target,
            Stream export,
            RangeTransferRecord freeze,
            string? prior)
        {
            var manifest = await RangeTransferChunks.SendAsync(
                freeze,
                export,
                export.Length,
                async (sequence, data, digest, ct) =>
                {
                    _ = await target.TransferAsync(new RangeTransferRecord(_identity, default, RangeTransferStep.Chunk, freeze.Position, sequence, digest, data), ct);
                },
                _token);
            var seal = await target.TransferAsync(new RangeTransferRecord(_identity, default, RangeTransferStep.Seal, freeze.Position, manifest.Count, manifest.Digest), _token);
            Decide(RangeHandoffProgress.CatalogStep(_state, _identity, freeze, seal, manifest));
            var activation = await target.TransferAsync(RangeHandoffProgress.ParticipantStep(_state, _identity, freeze, seal), _token);
            _ = await Assert.That(Covers(target.Prefix, Key)).IsFalse();
            _ = await Assert.That(target.Lookup(Key, _token)).IsEqualTo(prior);
            Decide(RangeHandoffProgress.CatalogStep(_state, _identity, freeze, activation, null));
            var publication = await target.TransferAsync(RangeHandoffProgress.ParticipantStep(_state, _identity, freeze, activation), _token);
            _ = await Assert.That(Covers(target.Prefix, Key)).IsTrue();
            _ = await Assert.That(_trace.Serve(Cache, Key, Target, _successor.Epoch)).IsTrue();
            var overwrite = await target.ApplySetAsync(target.Set(Key, 17), 8, 0, _token);
            _ = await Assert.That(_trace.InvokeRead(Cache, Key, "fresh", overwrite.Sequence + 1)).IsTrue();
            return (publication, overwrite);
        }

        private async Task VerifyRetirementAsync(ResponseLog source, ResponseLog target, RangeResponseRound held, ulong index, string? prior, bool linearized)
        {
            _ = await Assert.That(_mirror.Revision).IsLessThan(_state.Revision);
            _ = await Assert.That(_mirror.Ranges!.Routes.AsSpan().Contains(_moving)).IsTrue();
            _ = await Assert.That(target.Lookup(_companion, _token)).IsEqualTo("10");
            _ = await Assert.That(source.Lookup(_companion, _token)).IsNull();
            _ = await Assert.That(source.Lookup(Key, _token)).IsNull();
            _ = await Assert.That(source.Prefix.Covers(Cluster, index, 1, held.Term, Cache, Key)).IsFalse();
            _ = await Assert.That(Covers(source.Prefix, Key)).IsFalse();
            _ = await Assert.That(Covers(source.Prefix, Anchor)).IsTrue();
            _ = NodeExceptionAssert.For<ServerCallException>().Throws(source, static log => log.Participant.PrepareMutation(log.Set(Key, 99)));
            _ = await Assert.That(_trace.Read(held, in Voters[0], Votes(held), source.Index, prior)).IsFalse();
            _ = await Assert.That(linearized).IsTrue();
        }

        private async Task VerifyFreshAsync(ResponseLog target, RangeResponseRound overwrite)
        {
            var current = new ReplicaReadIndexRound(target.Term, 3, 0);
            var read = current.ConfirmAsync(target.Index, static i => i, static _ => { }, _token);
            var now = await target.HeartbeatAsync(_token);
            current.Observe(current.Ticket(), 1, in now);
            var observed = Write(Target, target.Term, 2, overwrite.Sequence + 2, await read, "fresh", null);
            _ = await Assert.That(_trace.Read(observed, in Voters[0], Votes(observed), target.Index, null)).IsFalse();
            _ = await Assert.That(_trace.Read(observed, in Voters[0], Votes(observed), target.Index, target.Lookup(Key, _token))).IsTrue();
        }

        private void Decide(RangeCatalogCommand command)
        {
            var next = RangeDecisionLedger.Apply(_state, command, _state.Revision + 1, 1);
            if (next.Revision <= _state.Revision)
                throw new InvalidDataException("Rejected catalog transition.");
            _state = _mirror = next;
        }
    }

    /// <summary>Three durable voters share a materialized cache. The fixture controls deliveries and leader selection.</summary>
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

        private RangeServingPrefix? _prefix;

        internal ResponseLog(string root, Guid group, Func<CatalogCheckpoint> catalog, RangeResponseTrace trace)
        {
            _group = group;
            _trace = trace;
            for (var i = 0; i < Members.Length; i++)
            {
                _logs[i] = new FollowerLog(
                    Path.Join(root, Members[i]),
                    Name,
                    GroupComposition.Create(Name),
                    NullLogger<FollowerLog>.Instance,
                    new FollowerLogOptions
                    {
                        LocalNodeId = Members[i],
                        TimeProvider = TimeProvider.System,
                        ShutdownTimeProvider = TimeProvider.System,
                    },
                    Cluster);
            }

            var inventory = new NodeCache<SlotValue>(TimeProvider.System, null, (null, true), expiry: DeadlineAuthority.CommittedRecords);
            var physical = new AcorinCacheAdapter<StoredValue>(inventory, TimeProvider.System);
            _raw = physical;
            _cache = new RequestCacheAdapter<StoredValue>(physical);
            Participant = new RangeParticipant(
                Cluster,
                group,
                catalog,
                new RangeTransferPayload(inventory.RangeKeys(), physical, this),
                static (_, _) => Task.CompletedTask);
        }

        internal RangeParticipant Participant { get; }

        internal RangeServingPrefix Prefix
        {
            get => _prefix ?? Utils.ThrowHelper.Throw<RangeServingPrefix>(new InvalidDataException("Missing prefix."));
            private set => _prefix = value;
        }

        internal ulong Index { get; private set; }

        internal ulong Term { get; private set; } = 1;

        private string Name => _group.ToString("N");

        public ValueTask SetEntryAsync(
            string operationId,
            CacheKey cacheKey,
            NodeCacheEntry<StoredValue> entry,
            int? encodedLength,
            (bool ReplicaApply, object? Scope) mutation,
            CancellationToken cancellationToken) =>
            _cache.SetEntryAsync(operationId, cacheKey, entry, encodedLength, cancellationToken);

        public ValueTask<bool> RemoveAsync(
            string operationId,
            CacheKey cacheKey,
            bool replicaApply,
            CancellationToken cancellationToken,
            object? scope = null,
            ReplicaEntryOrigin retiredThrough = default)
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
            _ = await CommitAsync(ReplicaVotingRecordCodec.Encode(new ReplicaVotingRecord(1, 1, [.. Members], in voting)), token);
            await AppliedAsync(token);
            var seed = Image(_group, new HandoffLogPosition(1, 1), routes, []);
            Func<ulong, ReadOnlyMemory<byte>> capture = _ => seed.Pack();
            foreach (IFollowerLog log in _logs)
            {
                log.BindRangeCapture(Cluster, capture);
                _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
            }

            await ElectAsync(0, token);
        }

        internal async Task ElectAsync(int candidate, CancellationToken token)
        {
            var status = await _logs[candidate].GetStatusAsync(token);
            var ballot = new ElectionVoteRequest(Members[candidate], Term + 1, status.LastLogIndex, status.LastLogTerm);
            foreach (var i in new[] { candidate, (candidate + 1) % Members.Length })
                _ = await Assert.That((await _logs[i].RequestVoteAsync(ballot, token)).Granted).IsTrue();

            _leader = candidate;
            Term = ballot.Term;
            var noop = new ReplicaLogRecord(
                Index + 1,
                Term,
                ReplicaLeaderOperationId.Create(Term, Index + 1),
                ReplicaLeaderOperationId.OperationScope,
                ReplicaLeaderOperationId.Fingerprint(Name, Term),
                GroupRecordKinds.LeaderTerm,
                string.Empty,
                default,
                ReplicaLeaderOperationId.MutationKind,
                default,
                ReplicaOutcomeCodec.NotApplied,
                0,
                DateTime.UnixEpoch.Ticks,
                0);
            _ = await CommitAsync(ReplicaLogCodec.Encode(in noop), token);
            Prefix = await Participant.RestoreAsync(_logs[_leader], Index, token) ?? Utils.ThrowHelper.Throw<RangeServingPrefix>(new InvalidDataException("Missing prefix."));
            await AppliedAsync(token);
            _ = await Assert.That(_trace.Establish(_group, Term, 1, in Voters[_leader], Voters)).IsTrue();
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
            var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000 + Convert.ToInt64(Index));
            var operation = Guid.CreateVersion7(time).ToString("N");
            var value = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(number), Convert.ToInt64(Index) + 1);
            return new ReplicaLogRecord(
                Index + 1,
                Term,
                operation,
                Cache,
                ReplicaOperationFingerprints.Set(operation, Cache, key, value),
                GroupRecordKinds.UserMutation,
                Cache,
                Encoding.UTF8.GetBytes(key),
                ReplicaMutationKinds.Set,
                ReplicaCacheApplier.EncodeEntry(value),
                ReplicaOutcomeCodec.Applied,
                0,
                time.UtcTicks,
                0);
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
            var entry = new FollowerLogEntry(record.LogIndex, Term, Participant.PrepareMutation(in record));
            var request = new FollowerLogAppendRequest(Members[_leader], Term, Index, _previousTerm, Index, new[] { entry });
            var local = await _logs[_leader].AppendAsync(request, token);
            _ = await Assert.That(local.Success).IsTrue();
            _ = await Assert.That((await _logs[_leader].GetStatusAsync(token)).CommitIndex).IsLessThan(record.LogIndex);
            var item = Write(_group, Term, 1, 4, record.LogIndex, record.OperationId, "12");
            _ = await Assert.That(_trace.Apply(item, in Voters[_leader], [new RangeResponseReply(item, Voters[_leader], local.CurrentTerm, local.Success)])).IsFalse();
            return item;
        }

        internal async Task<RangeResponseRound> ApplySetAsync(ReplicaLogRecord record, ulong sequence, int ordinal, CancellationToken token)
        {
            var entry = await CommitAsync(Participant.PrepareMutation(in record), token);
            Prefix = await Participant.ApplyMutationAsync(entry, _cache, null, token);
            await AppliedAsync(token);
            var decoded = RangeMutationCodec.Read(entry.Payload, new HandoffLogPosition(entry.LogIndex, entry.Term), out var authority);
            var key = Encoding.UTF8.GetString(decoded.KeyPayload.Span);
            var receipt = Prefix.Image.Receipts[^1];
            _ = await Assert.That(receipt.OperationId).IsEqualTo(decoded.OperationId);
            _ = await Assert.That(receipt.OutcomePayload.Span.SequenceEqual(decoded.OutcomePayload.Span)).IsTrue();
            var round = new RangeResponseRound(
                _group,
                entry.Term,
                1,
                sequence,
                entry.LogIndex,
                ordinal,
                authority.Route.Epoch,
                Cache,
                key,
                receipt.OperationId,
                Lookup(key, token));
            var votes = new RangeResponseReply[_logs.Length];
            for (var i = 0; i < votes.Length; i++)
                votes[i] = new RangeResponseReply(round, Voters[i], _responses[i].CurrentTerm, _responses[i].Success);
            _ = await Assert.That(_trace.Apply(round, in Voters[_leader], votes)).IsTrue();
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
            for (var i = 0; i < _logs.Length; i++)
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
