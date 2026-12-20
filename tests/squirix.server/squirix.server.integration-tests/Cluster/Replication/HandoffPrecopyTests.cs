using System;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks the provisional lane, pinned source history and final image across Raft term changes.</summary>
public sealed class HandoffPrecopyTests
{
    internal const int Slot = 12_739;
    internal static readonly Guid Cluster = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    internal static readonly Guid Source = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    internal static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    internal static readonly HandoffInterval Intent = new(Slot, Source, Target, 1, 7, 8, null, null);

    /// <summary>A sealed generation stays pinned across reopen and cannot certify an unapplied or replaced fence.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task SourcePinSurvivesTermChange(CancellationToken token)
    {
        using var directory = new TempDirectory("precopy-source");
        var anchor = new HandoffLogPosition(1, 1);
        await using (var original = Open(directory, Source))
        {
            await original.OpenSeededAsync(token);
            await AppendAsync(original, [Mutation(1, 1, 10)], token);
            var image = ImageBytes(10, 1);
            await AppendAsync(original, Precopy(anchor, 2, image, true), token);
            _ = await Assert.That((await original.AdvanceAppliedAsync(4, token)).Success).IsTrue();
            _ = await Assert.That(await original.CompactThroughAsync(4, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
        }

        await using var reopened = Open(directory, Source);
        await reopened.OpenAsync(token);
        var fence = new ReplicaSourceHandoffRecord(1, Cluster, new(6, 2), ReplicaSourceHandoffAction.Freeze, Intent);
        var final = new FollowerLogEntry(6, 2, ReplicaSourceHandoffCodec.Encode(fence));
        await AppendAsync(reopened, [Mutation(5, 2, 19), final], token);
        IFollowerLog log = reopened;
        var candidate = (await log.ReadPrecopyStageAsync(Slot, 6, token))!;
        (HandoffLogPosition? Anchor, HandoffLogPosition? Ready) expected = (anchor, new HandoffLogPosition(4, 1));
        _ = await Assert.That((candidate.SourceFreeze, candidate.Ready)).IsEqualTo(expected);
        _ = await Assert.That(await HandoffPrecopy.CoversFenceAsync(log, candidate, fence, 5, token)).IsFalse();
        _ = await Assert.That(await HandoffPrecopy.CoversFenceAsync(log, candidate, fence with { Position = new(6, 3) }, 6, token)).IsFalse();
        _ = await Assert.That(await HandoffPrecopy.CoversFenceAsync(log, candidate, fence, 6, token)).IsTrue();
        var gapped = candidate with { FirstIndex = 3 };
        _ = await Assert.That(await HandoffPrecopy.CoversFenceAsync(log, gapped, fence, 6, token)).IsFalse();
        _ = await Assert.That(await log.ReadTargetStageAsync(Slot, 6, token)).IsNull();
    }

    /// <summary>The retained suffix preserves overwrites, expiration and all members of an atomic removal.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task SuffixReplaysCommittedEffects(CancellationToken token)
    {
        using var directory = new TempDirectory("precopy-suffix");
        await using var source = Open(directory, Source);
        await source.OpenSeededAsync(token);
        FollowerLogEntry[] before =
        [
            Mutation(1, 1, 10),
            Mutation(2, 1, 20, "{123456789}b"),
            Mutation(3, 1, 30, "{123456789}c"),
            Mutation(4, 1, 40, "{123456789}d"),
            Mutation(5, 1, 50, "{123456789}e"),
        ];
        await AppendAsync(source, before, token);
        byte[] snapshot =
        [
            .. ImageBytes(10, 1),
            .. ImageBytes(20, 2, "{123456789}b"),
            .. ImageBytes(30, 3, "{123456789}c"),
            .. ImageBytes(40, 4, "{123456789}d"),
            .. ImageBytes(50, 5, "{123456789}e"),
        ];
        await AppendAsync(source, Precopy(new(5, 1), 6, snapshot, true), token);
        FollowerLogEntry[] updates = [Mutation(9, 2, 19), Expiration(10, 2), DeletePair(11, 2)];
        var fence = new ReplicaSourceHandoffRecord(1, Cluster, new(12, 2), ReplicaSourceHandoffAction.Freeze, Intent);
        await AppendAsync(source, [.. updates, new FollowerLogEntry(12, 2, ReplicaSourceHandoffCodec.Encode(fence))], token);
        IFollowerLog log = source;
        var candidate = (await log.ReadPrecopyStageAsync(Slot, 12, token))!;
        var replay = await ReplicaPrecopyReplay.RecoverAsync(log, candidate, fence, 12, token);
        _ = await Assert.That(replay).IsNotNull();
        await VerifyReplayedStateAsync(replay!, [.. before, .. updates], token);
    }

    /// <summary>The provisional lane can reuse only exact unchanged bytes and disappears after final activation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task TargetReusesOnlyExactFinalBytes(CancellationToken token)
    {
        using var directory = new TempDirectory("precopy-target");
        var anchor = new HandoffLogPosition(3, 1);
        var fence = new HandoffLogPosition(9, 2);
        var unchanged = ImageBytes(10, 1);
        var changed = ImageBytes(19, 2);
        await using (var original = Open(directory, Target))
        {
            await original.OpenSeededAsync(token);
            await AppendAsync(original, Precopy(anchor, 1, unchanged, false), token);
        }

        await using var target = Open(directory, Target);
        await target.OpenAsync(token);
        IFollowerLog log = target;
        _ = await Assert.That(await log.ReadTargetStageAsync(Slot, 3, token)).IsNull();
        var reused = await PrecopiedHandoffChunk.ReadAsync(log, ReuseRequest(fence, unchanged), token);
        _ = await Assert.That(reused.Span.SequenceEqual(unchanged)).IsTrue();
        _ = await Assert.That((await PrecopiedHandoffChunk.ReadAsync(log, ReuseRequest(fence, changed), token)).IsEmpty).IsTrue();
        _ = await Assert.That((await PrecopiedHandoffChunk.ReadAsync(log, ReuseRequest(anchor, unchanged), token)).IsEmpty).IsTrue();

        var ready = new HandoffLogPosition(5, 2);
        var manifest = Digest(changed);
        var stage = Stage(new(4, 2), ReplicaTargetStageAction.Chunk, fence) with { Payload = changed };
        var seal = Stage(ready, ReplicaTargetStageAction.Seal, fence) with { Digest = manifest, Sequence = 1 };
        var activate = seal with { Position = new(6, 2), Action = ReplicaTargetStageAction.Activate, ActivationDecisionIndex = 19, SealedAt = ready };
        await AppendAsync(target, [Entry(stage), Entry(seal), Entry(activate)], token);
        _ = await Assert.That(await log.ReadPrecopyStageAsync(Slot, 6, token)).IsNull();
        var after = await log.ReadTargetStageAsync(Slot, 6, token);
        _ = await Assert.That((after!.Digest, after.ActivationDecisionIndex)).IsEqualTo((manifest, 19UL));
    }

    /// <summary>Stale provisional bytes cannot extend the retention budget or reopen after a committed abort.</summary>
    [Test]
    public async Task PrecopyBudgetAndAbortAreIrrevocable()
    {
        var history = new ReplicaTargetStageHistory();
        var anchor = new HandoffLogPosition(1, 1);
        foreach (var row in Precopy(anchor, 2, ImageBytes(10, 1), true))
            history.Record(row.LogIndex, row.Term, row.PayloadSpan);

        _ = await Assert.That(history.Pins(3)).IsTrue();
        _ = await Assert.That(history.Pins(2UL + HandoffPrecopy.MaximumEntries)).IsFalse();
        var abort = Stage(new(5, 1), ReplicaTargetStageAction.Abort, null) with { AbortIndex = 9, SourceImage = true };
        var late = Stage(new(6, 1), ReplicaTargetStageAction.BeginPrecopy, new HandoffLogPosition(5, 1)) with { SourceImage = true };
        history.Record(5, 1, Entry(abort).PayloadSpan);
        history.Record(6, 1, Entry(late).PayloadSpan);
        _ = await Assert.That(history.Pins(6)).IsFalse();
        _ = await Assert.That(history.PrecopiesAt(6).ContainsKey(Slot)).IsFalse();
        _ = await Assert.That(history.At(6)[Slot].IsAborted).IsTrue();
    }

    /// <summary>Peers distinguish an invisible image from a final image whose chunks can reuse it.</summary>
    [Test]
    public async Task WireDistinguishesPrecopyAndFinal()
    {
        var provisional = HandoffPeerReceipt.Parser.ParseFrom(new HandoffPeerReceipt { IsPrecopy = true, Chunks = 1 }.ToByteArray());
        var final = HandoffPeerReceipt.Parser.ParseFrom(new HandoffPeerReceipt { CanReusePrecopy = true, Chunks = 1 }.ToByteArray());
        _ = await Assert.That((provisional.IsPrecopy, provisional.CanReusePrecopy)).IsEqualTo((true, false));
        _ = await Assert.That((final.IsPrecopy, final.CanReusePrecopy)).IsEqualTo((false, true));

        var basis = new HandoffLogPosition(5, 1);
        var ready = new HandoffLogPosition(6, 1);
        var request = new HandoffPeerRequest
        {
            Cluster = Cluster,
            Intent = Intent,
            Step = HandoffPeerStep.StagePrecopiedChunk,
            Freeze = basis,
            Ready = ready,
            Digest = ReplicaTargetStageDigest.Hash([4]),
        };
        var decoded = HandoffPeerRequest.Parser.ParseFrom(request.ToByteArray());
        _ = await Assert.That((decoded.ForSource, decoded.Step, decoded.Digest)).IsEqualTo((false, request.Step, request.Digest));
    }

    internal static async Task VerifyReplayedStateAsync(
        ReplicaPrecopyReplay replay, FollowerLogEntry[] history, CancellationToken token)
    {
        var cache = new AcorinCacheAdapter<StoredValue>(new NodeCache<SlotValue>(TimeProvider.System, null, (null, true), expiry: DeadlineAuthority.CommittedRecords), TimeProvider.System);
        var logical = new RequestCacheAdapter<StoredValue>(cache);
        foreach (var entry in history)
        {
            var record = ReplicaLogCodec.DecodeBorrowed(entry.Payload)!.Value;
            await ReplicaCacheApplier.ApplyAsync(logical, in record, token);
        }

        var values = new Dictionary<CacheKey, long>();
        await foreach (var entry in replay.AtFenceAsync(cache, token).WithCancellation(token))
        {
            _ = await Assert.That(JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(entry.Payload.Span, entry.ExpiresUtcTicks, out var value, out _)).IsTrue();
            values.Add(new CacheKey(entry.CacheName, Encoding.UTF8.GetString(entry.Key.Span)), value!.Value.Integer);
        }

        _ = await Assert.That(values.Count).IsEqualTo(2);
        _ = await Assert.That(values[new CacheKey("alpha", "{123456789}a")]).IsEqualTo(19L);
        _ = await Assert.That(values[new CacheKey("alpha", "{123456789}e")]).IsEqualTo(50L);
    }

    internal static FollowerLogEntry[] Precopy(HandoffLogPosition anchor, ulong first, byte[] image, bool sourceImage)
    {
        var open = Stage(new(first, 1), ReplicaTargetStageAction.BeginPrecopy, anchor) with { SourceImage = sourceImage };
        return
        [
            Entry(open),
            Entry(open with { Position = new(first + 1, 1), Action = ReplicaTargetStageAction.PrecopyChunk, Payload = image }),
            Entry(open with { Position = new(first + 2, 1), Action = ReplicaTargetStageAction.PrecopySeal, Sequence = 1, Digest = Digest(image) }),
        ];
    }

    internal static HandoffPeerRequest ReuseRequest(HandoffLogPosition fence, byte[] image) =>
        new() { Cluster = Cluster, Intent = Intent, Step = HandoffPeerStep.StagePrecopiedChunk, Freeze = fence, Digest = ReplicaTargetStageDigest.Hash(image) };

    internal static byte[] ImageBytes(long value, long version, string key = "{123456789}a")
    {
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(value), version);
        var item = new ReplicaHandoffImageItem(new ReplicaStateEntry("alpha", Encoding.UTF8.GetBytes(key), ReplicaCacheApplier.EncodeEntry(entry), 0));
        return ReplicaHandoffImageCodec.Encode(in item);
    }

    internal static FollowerLogEntry Mutation(ulong index, ulong term, long value, string key = "{123456789}a")
    {
        var name = index.ToString(CultureInfo.InvariantCulture);
        var entry = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(value), long.CreateChecked(index));
        var record = new ReplicaLogRecord(
            index, term, name, "alpha", new byte[] { 1 }, GroupRecordKinds.UserMutation, "alpha", Encoding.UTF8.GetBytes(key), ReplicaMutationKinds.Set, ReplicaCacheApplier.EncodeEntry(entry), ReplicaOutcomeCodec.Applied, 0, 0, 0);
        return new FollowerLogEntry(index, term, ReplicaLogCodec.Encode(in record));
    }

    internal static FollowerLogEntry Expiration(ulong index, ulong term)
    {
        var record = new ReplicaLogRecord(
            index, term, "expire", "alpha", new byte[] { 2 }, GroupRecordKinds.Expiration, "alpha", Encoding.UTF8.GetBytes("{123456789}b"), ReplicaMutationKinds.Expire, default, ReplicaOutcomeCodec.NotApplied, 1, 0, 0);
        return new FollowerLogEntry(index, term, ReplicaLogCodec.Encode(in record));
    }

    internal static FollowerLogEntry DeletePair(ulong index, ulong term)
    {
        string[] keys = ["{123456789}c", "{123456789}d"];
        var record = new ReplicaLogRecord(
            index, term, "remove-pair", "alpha", new byte[] { 3 }, GroupRecordKinds.UserMutation, "alpha", Encoding.UTF8.GetBytes(keys[0]), ReplicaAtomicRemove.Kind, ReplicaAtomicRemove.EncodeKeys(keys), ReplicaAtomicRemove.EncodeRemoved(keys.Length), 0, 0, 0);
        return new FollowerLogEntry(index, term, ReplicaLogCodec.Encode(in record));
    }

    internal static ReplicaTargetStageRecord Stage(HandoffLogPosition position, ReplicaTargetStageAction action, HandoffLogPosition? basis) =>
        new(1, Cluster, position, action, Intent, basis);

    internal static string Digest(byte[] payload) =>
        ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, ReplicaTargetStageDigest.Hash(payload));

    internal static FollowerLogEntry Entry(ReplicaTargetStageRecord stage) =>
        new(stage.Position.Index, stage.Position.Term, ReplicaTargetStageCodec.Encode(stage));

    internal static FollowerLog Open(string directory, Guid id)
    {
        var group = id.ToString("N");
        return new FollowerLog(directory, group, GroupComposition.Create(group), NullLogger<FollowerLog>.Instance, TimeProvider.System);
    }

    internal static async Task AppendAsync(FollowerLog log, FollowerLogEntry[] entries, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token);
        var term = entries[0].Term;
        var append = new FollowerLogAppendRequest($"term-{term}", term, status.LastLogIndex, status.LastLogTerm, status.CommitIndex, entries);
        _ = await Assert.That((await log.AppendAsync(append, token)).Success).IsTrue();
        _ = await Assert.That((await log.AdvanceCommitAsync(entries[^1].LogIndex, token)).Success).IsTrue();
    }
}
