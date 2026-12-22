using System;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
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

/// <summary>Exercises delayed publication and stale catalog decisions with real group journals.</summary>
public sealed class HandoffPublicationTests
{
    private const string Cache = "alpha";
    private const string Neighbor = "untouched{neighbor}";

    /// <summary>A staged image cannot roll back acknowledged sibling or unrelated writes on publication or replay.</summary>
    /// <param name="reverse">Reverse which activation is delayed.</param>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task DelayedActivationKeepsNeighborReceipts(bool reverse, CancellationToken token)
    {
        using var directory = new TempDirectory("neighbor-publish");
        var (lateKey, earlyKey) = reverse ? ("x{right}", "x{left}") : ("x{left}", "x{right}");
        var (lateChunk, lateSeal) = Prepare(lateKey, 1, 10, 8);
        var (earlyChunk, earlySeal) = Prepare(earlyKey, 3, 20, 10);
        await using (var log = Open(directory, Target))
        {
            await log.OpenSeededAsync(token);
            await AppendAsync(log, [Entry(lateChunk), Entry(lateSeal), Entry(earlyChunk), Entry(earlySeal)], token);
            var activation = Activate(earlySeal, 5);
            await AppendAsync(log, [Entry(activation), Write(6, earlyKey, 21), Write(7, Neighbor, 31)], token);
            var (apply, cache) = CreateState(log);
            await apply.CatchUpAsync(log, 0, 7, token);
            await VerifyWritesAsync(log, cache, earlyKey, token);
            await AppendAsync(log, [Entry(Activate(lateSeal, 8))], token);
            await apply.CatchUpAsync(log, 7, 8, token);
            await VerifyWritesAsync(log, cache, earlyKey, token);
            _ = await Assert.That(cache.GetValue(new CacheKey(Cache, lateKey), token).Value.Integer).IsEqualTo(10L);
            await Console.Out.WriteLineAsync($"activation prepared={lateSeal.Position} sibling={activation.Position} applied={apply.AppliedIndex}".AsMemory(), token);
        }

        await using var successor = Open(directory, Target);
        await successor.OpenAsync(token);
        _ = await successor.ObserveTermAsync(2, token);
        var (replay, reopened) = CreateState(successor);
        await replay.CatchUpAsync(successor, 0, 8, token);
        await VerifyWritesAsync(successor, reopened, earlyKey, token);
        _ = await Assert.That(reopened.GetValue(new CacheKey(Cache, lateKey), token).Value.Integer).IsEqualTo(10L);
    }

    /// <summary>Restoring a retired source from a compacted log denies both hits and misses under an old catalog revision.</summary>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    public async Task CompactedRetirementRejectsStaleMirror(CancellationToken token)
    {
        using var directory = new TempDirectory("source-mirror");
        var freeze = new ReplicaSourceHandoffRecord(1, LegacyCluster, new(1, 1), ReplicaSourceHandoffAction.Freeze, Intent);
        var release = new ReplicaSourceHandoffRecord(1, LegacyCluster, new(2, 1), ReplicaSourceHandoffAction.Retire, Intent, 11, freeze.Position, new(90, 4), new(91, 4));
        await using (var source = Open(directory, Source))
        {
            await source.OpenSeededAsync(token);
            FollowerLogEntry[] entries =
            [
                new FollowerLogEntry(1, 1, ReplicaSourceHandoffCodec.Encode(freeze)),
                new FollowerLogEntry(2, 1, ReplicaSourceHandoffCodec.Encode(release)),
            ];
            await AppendAsync(source, entries, token);
            _ = await Assert.That((await source.AdvanceAppliedAsync(2, token)).Success).IsTrue();
            _ = await Assert.That(await source.CompactThroughAsync(2, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        await using var restored = Open(directory, Source);
        await restored.OpenAsync(token);
        _ = await restored.ObserveTermAsync(2, token);
        IFollowerLog log = restored;
        var mirror = new Mirror();
        var sourceAuthority = new ReplicaSourceAuthority(mirror, restored.GroupId);
        sourceAuthority.Restore(await log.ReadSourceFencesAsync(2, token));
        var exclusion = sourceAuthority.Read(Intent.Slot)!;
        _ = await Assert.That(exclusion.Frozen).IsNull();
        _ = await Assert.That(exclusion.RetiredAll).IsTrue();
        foreach (var key in new[] { "{123456789}a", "{123456789}absent" })
        {
            _ = await Assert.That(sourceAuthority.Blocks(Cache, key)).IsTrue();
            mirror.ReturnEpoch = Intent.Epoch;
            _ = await Assert.That(sourceAuthority.Blocks(Cache, key)).IsTrue();
            mirror.ReturnEpoch = 0;
        }

        var evidence = $"source mirrorRevision={Intent.ClaimIndex} compacted=2 term=2 retiredEpoch={exclusion.Epoch} retiredAttempt={exclusion.AttemptIndex}";
        await Console.Out.WriteLineAsync(evidence.AsMemory(), token);
        mirror.ReturnEpoch = Intent.Epoch + 2;
        _ = await Assert.That(sourceAuthority.Blocks(Cache, "{123456789}a")).IsFalse();
    }

    private static (ReplicaTargetStageRecord Chunk, ReplicaTargetStageRecord Seal) Prepare(string key, ulong index, long value, ulong attempt)
    {
        var intent = Intent with { Slot = RedisHashSlot.GetSlot(key), AttemptIndex = attempt };
        var bytes = ImageBytes(value, 1, key);
        var chunk = Stage(new(index, 1), ReplicaTargetStageAction.Chunk, new HandoffLogPosition(1, 1)) with { Intent = intent, Payload = bytes };
        var seal = chunk with
        {
            Position = new(index + 1, 1),
            Payload = default,
            Action = ReplicaTargetStageAction.Seal,
            Sequence = 1,
            Digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(bytes)),
        };
        return (chunk, seal);
    }

    private static ReplicaTargetStageRecord Activate(ReplicaTargetStageRecord seal, ulong index) =>
        seal with { Action = ReplicaTargetStageAction.Activate, Position = new(index, 1), SealedAt = seal.Position, ActivationDecisionIndex = 10 + index };

    private static FollowerLogEntry Write(ulong index, string key, long value)
    {
        var entry = Mutation(index, 1, value, key);
        var now = TimeProvider.System.GetUtcNow().UtcTicks;
        var record = ReplicaLogCodec.DecodeBorrowed(entry.Payload)!.Value with { DecidedUtcTicks = now, ResolvedUtcTicks = now };
        return new FollowerLogEntry(index, 1, ReplicaLogCodec.Encode(in record));
    }

    private static (ReplicaGroupApplier Apply, ICacheOwner<StoredValue> Cache) CreateState(FollowerLog log)
    {
        var cache = new AcorinCacheAdapter<StoredValue>(new NodeCache<SlotValue>(TimeProvider.System, null, (null, true), expiry: DeadlineAuthority.CommittedRecords), TimeProvider.System);
        var local = new RequestCacheAdapter<StoredValue>(cache);
        log.Idempotency.MarkOutcomesRebuilt();
        var applier = new ReplicaGroupApplier(local, NullLogger.Instance, log.GroupId, "replacement")
        {
            ReplicaGroup = Target,
            SourceAuthority = new ReplicaSourceAuthority(),
            TargetActivation = new ReplicaTargetActivation(local, cache, static _ => null, new Mirror()),
        };
        return (applier, cache);
    }

    private static async Task VerifyWritesAsync(FollowerLog log, ICacheOwner<StoredValue> cache, string early, CancellationToken token)
    {
        foreach (var (id, key, expected, index) in new[] { ("6", early, 21L, 6UL), ("7", Neighbor, 31L, 7UL) })
        {
            var lookup = log.Idempotency.Lookup(Cache, id, [1], out var receipt);
            _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That(receipt.LogIndex).IsEqualTo(index);
            _ = await Assert.That(cache.GetValue(new CacheKey(Cache, key), token).Value.Integer).IsEqualTo(expected);
        }
    }

    private const int Slot = 12_739;
    private static readonly Guid LegacyCluster = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Source = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly HandoffInterval Intent = new(Slot, Source, Target, 1, 7, 8, null, null);

    private static byte[] ImageBytes(long value, long version, string key = "{123456789}a")
    {
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(value), version);
        var item = new ReplicaHandoffImageItem(new ReplicaStateEntry("alpha", Encoding.UTF8.GetBytes(key), ReplicaCacheApplier.EncodeEntry(entry), 0));
        return ReplicaHandoffImageCodec.Encode(in item);
    }

    private static FollowerLogEntry Mutation(ulong index, ulong term, long value, string key = "{123456789}a")
    {
        var name = index.ToString(CultureInfo.InvariantCulture);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(value), long.CreateChecked(index));
        var record = new ReplicaLogRecord(
            index, term, name, "alpha", new byte[] { 1 }, GroupRecordKinds.UserMutation, "alpha", Encoding.UTF8.GetBytes(key), ReplicaMutationKinds.Set, ReplicaCacheApplier.EncodeEntry(entry), ReplicaOutcomeCodec.Applied, 0, 0, 0);
        return new FollowerLogEntry(index, term, ReplicaLogCodec.Encode(in record));
    }

    private static ReplicaTargetStageRecord Stage(HandoffLogPosition position, ReplicaTargetStageAction action, HandoffLogPosition? basis) =>
        new(1, LegacyCluster, position, action, Intent, basis);

    private static FollowerLogEntry Entry(ReplicaTargetStageRecord stage) =>
        new(stage.Position.Index, stage.Position.Term, ReplicaTargetStageCodec.Encode(stage));

    private static FollowerLog Open(string directory, Guid id)
    {
        var group = id.ToString("N");
        return new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
    }

    private static async Task AppendAsync(FollowerLog log, FollowerLogEntry[] entries, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token);
        var term = entries[0].Term;
        var append = new FollowerLogAppendRequest($"term-{term}", term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, entries);
        _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(entries[^1].LogIndex, token)).Success).IsTrue();
    }

    private sealed class Mirror : ISlotEpochAuthority
    {
        internal ulong ReturnEpoch { get; set; }

        public bool IsPublishedSource(Guid source, ulong index, string cache, string key) => false;

        public bool ServesAfter(string group, string cache, string key, int slot, ulong epoch) =>
            ReturnEpoch > epoch && string.Equals(group, Source.ToString("N"), StringComparison.Ordinal);

        public bool HasPublishedActivation(HandoffInterval intent, ulong decisionIndex) => false;

        public bool? IsSourceAssignedLocally(Guid source, ulong decisionIndex) => false;

        public bool? CanApplyActivation(HandoffInterval intent, ulong decisionIndex, string cache, string key) =>
            intent.Target == Target && decisionIndex > intent.AttemptIndex;
    }
}
