using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class RangeHandoffElectionTests
{
    /// <summary>Only the committed bytes can be sealed after a lost chunk response and target election.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task DuplicateCannotReplaceSealedChunk(CancellationToken token)
    {
        using var root = new TempDirectory("duplicate-range-chunk");
        await using var target = new Group(root, B);
        await target.StartAsync(token);
        var id = RangeHandoffProof.Identity(Cluster, First);
        byte[] payload = [1, 2, 3];
        byte[] swapped = [1, 2, 4];
        var chunk = new RangeTransferRecord(
            id,
            new HandoffLogPosition(target.Index + 1, target.Term),
            RangeTransferStep.Chunk,
            new HandoffLogPosition(8, 2),
            0,
            ReplicaTargetStageDigest.Hash(payload),
            payload);
        await target.AppendAsync(chunk, token);
        await target.ReplaceAfterReopenAsync(root, token);
        var position = new HandoffLogPosition(target.Index + 1, target.Term);
        var wrong = chunk with { Position = position, Digest = ReplicaTargetStageDigest.Hash(swapped), Chunk = swapped };
        var prefix = target.Read(id)!;
        _ = await Assert.That(prefix.Sequence).IsEqualTo(1);
        _ = await Assert.That(prefix.Digest).IsEqualTo(ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, chunk.Digest));
        var image = new RangeGroupImage(Cluster, B, 1, new HandoffLogPosition(target.Index, target.Term), [], [], [], [chunk.Encode()]);
        var replay = RangeGroupImage.Unpack(image.Pack()).Restore();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((replay, wrong, Position: position), static pair => pair.replay.Append(pair.wrong.Encode(), pair.Position));
        var seal = new RangeTransferRecord(id, position, RangeTransferStep.Seal, chunk.Freeze, 1, prefix.Digest, Seal: position);
        var mixed = seal with { Digest = ReplicaTargetStageDigest.Extend(ReplicaTargetStageDigest.Empty, wrong.Digest) };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((replay, mixed, Position: position), static pair => pair.replay.Append(pair.mixed.Encode(), pair.Position));
        _ = await Assert.That(replay.Latest(id.Attempt)).IsEqualTo(prefix);
        await target.AppendAsync(seal, token);
        replay.Append(seal.Encode(), position);
        var late = wrong with { Position = new HandoffLogPosition(position.Index + 1, position.Term) };
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((replay, late, late.Position), static pair => pair.replay.Append(pair.late.Encode(), pair.Position));
        _ = await Assert.That(replay.Latest(id.Attempt)).IsEqualTo(target.Read(id));
    }

    /// <summary>Releasing a disjoint interval cannot discard the earlier frozen log during an election.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task EarlierPinOutlivesIndependentRelease(CancellationToken token)
    {
        using var root = new TempDirectory("two-range-pins");
        await using var group = new Group(root, A);
        await group.StartAsync(token);
        var cursor = HandoffBoundary.FromKey("cache", "abc"u8);
        var first = RangeHandoffProof.Identity(Cluster, First) with { Through = cursor };
        var second = first with { Plan = Fixture.Id(71), Attempt = Fixture.Id(72), After = cursor, Through = null };
        var left = await group.FreezePrecopyAsync(first, token);
        var right = await group.FreezePrecopyAsync(second, token);
        var released = await ReleaseAsync(right, 21);
        await group.ReplaceAfterReopenAsync(root, token);
        _ = await Assert.That(group.Term).IsGreaterThan(left.Position.Term);
        _ = await Assert.That(group.Read(first)).IsEqualTo(left);
        _ = await Assert.That(group.Read(second)).IsEqualTo(released);
        var log = group.LeaderLog;
        var state = await RecoverAsync();
        _ = await Assert.That(state.ForkReplay().Pins(left.Position.Index)).IsTrue();
        _ = await Assert.That(state.CanReconfigure(group.Index, 1)).IsFalse();
        log.BindRangeCapture(Cluster, index => state.CanReconfigure(index, 1) ? state.Image.Pack() : default);
        _ = await Assert.That(await log.CompactThroughAsync(group.Index, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
        _ = await Assert.That((await log.ReadEntriesAsync(left.Position.Index, 1, token)).Retained).IsTrue();

        var last = await ReleaseAsync(left, 22);
        state = await RecoverAsync();
        _ = await Assert.That(state.ForkReplay().Pins(group.Index)).IsFalse();
        _ = await Assert.That(await log.CompactThroughAsync(group.Index, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        var restored = (await log.ReadRangeImageAsync(token))!.Restore();
        _ = await Assert.That(restored.Latest(first.Attempt)).IsEqualTo(last);
        _ = await Assert.That(restored.Latest(second.Attempt)).IsEqualTo(released);
        return;

        async Task<RangeTransferRecord> ReleaseAsync(RangeTransferRecord item, ulong decision)
        {
            var release = item with
            {
                Position = new HandoffLogPosition(group.Index + 1, group.Term),
                Step = RangeTransferStep.ReleaseFence,
                Decision = new HandoffLogPosition(decision, 4),
            };
            await group.AppendAsync(release, token);
            return release;
        }

        async Task<RangeServingPrefix> RecoverAsync()
        {
            var suffix = await log.ReadEntriesAsync(left.Position.Index, 16, token);
            var history = new List<ReadOnlyMemory<byte>>();
            foreach (var item in suffix.Entries)
            {
                if (ReplicaEntryPolicy.IsRangeTransfer(item.PayloadSpan))
                    history.Add(item.Payload);
            }

            var image = new RangeGroupImage(Cluster, A, 1, new HandoffLogPosition(group.Index, group.Term), [Left], [new RangeRejectionFloor(0, Left.End, -1)], [], [.. history]);
            return new RangeServingPrefix(RangeGroupImage.Unpack(image.Pack()));
        }
    }

    /// <summary>A speculative export must match the committed suffix on the newly elected source.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task SourcePinSurvivesTermChange(CancellationToken token)
    {
        using var root = new TempDirectory("precopy-term");
        await using var group = new Group(root, A);
        await group.StartAsync(token);
        var id = RangeHandoffProof.Identity(Cluster, First);
        var cache = new RecoveryCache(-1);
        var unchanged = new CacheKey("cache", "abc");
        await group.WriteRecoveryValueAsync(unchanged.Key, cache, token);
        var anchor = new HandoffLogPosition(group.Index, group.Term);
        var copy = new RangePrecopy(id, anchor);
        var entry = cache.Values[unchanged];
        _ = await Assert.That(copy.TryAdd(unchanged, entry)).IsTrue();
        await group.ReplaceAfterReopenAsync(root, token);
        _ = await Assert.That(group.Term).IsGreaterThan(anchor.Term);
        var fence = await group.FreezePrecopyAsync(id, token);
        var log = group.LeaderLog;
        _ = await Assert.That(await copy.VerifyAsync(log, fence, group.Index - 1, token)).IsNull();
        var replaced = fence with { Freeze = fence.Freeze with { Term = group.Term + 1 }, Position = fence.Position with { Term = group.Term + 1 } };
        _ = await Assert.That(await copy.VerifyAsync(log, replaced, group.Index, token)).IsNull();
        var crossed = fence with { Identity = id with { Attempt = Guid.NewGuid() } };
        _ = await Assert.That(await copy.VerifyAsync(log, crossed, group.Index, token)).IsNull();
        var wrongTerm = new RangePrecopy(id, anchor with { Term = group.Term });
        _ = await Assert.That(wrongTerm.TryAdd(unchanged, entry)).IsTrue();
        _ = await Assert.That(await wrongTerm.VerifyAsync(log, fence, group.Index, token)).IsNull();
        var verified = await Assert.That(await copy.VerifyAsync(log, fence, group.Index, token)).IsNotNull();
        _ = await Assert.That(verified.Find(unchanged, entry)!.AsSpan().SequenceEqual(RangeTransferPayload.EncodeItem(unchanged, entry))).IsTrue();
    }

    /// <summary>Every affected member loses its speculative frame, including non-anchor keys in an atomic removal.</summary>
    /// <param name="evict">Whether the committed write evicts a key.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(true)]
    [Arguments(false)]
    public async Task SuffixReplaysCommittedEffects(bool evict, CancellationToken token)
    {
        using var root = new TempDirectory("precopy-effects");
        await using var group = new Group(root, A);
        await group.StartAsync(token);
        await SuffixReplay.VerifyAsync(group, root, evict, token);
    }

    private static class SuffixReplay
    {
        internal static async Task VerifyAsync(Group group, string root, bool evict, CancellationToken token)
        {
            var id = RangeHandoffProof.Identity(Cluster, First);
            var cache = new RecoveryCache(-1);
            string[] names = [LeftKey("a"), LeftKey("b"), LeftKey("c"), LeftKey("d"), LeftKey("e")];
            foreach (var key in names)
                await group.WriteRecoveryValueAsync(key, cache, token);

            var anchor = new HandoffLogPosition(group.Index, group.Term);
            var copy = new RangePrecopy(id, anchor);
            foreach (var key in names)
                _ = await Assert.That(copy.TryAdd(new CacheKey("cache", key), cache.Values[new CacheKey("cache", key)])).IsTrue();

            await group.ReplaceAfterReopenAsync(root, token);
            await group.CommitEffectsAsync(names, evict, token);
            var fence = await group.FreezePrecopyAsync(id, token);
            var verified = await Assert.That(await copy.VerifyAsync(group.LeaderLog, fence, group.Index, token)).IsNotNull();
            foreach (var key in names)
            {
                var prior = cache.Values[new CacheKey("cache", key)];
                var reusable = verified.Find(new CacheKey("cache", key), prior);
                _ = await Assert.That(reusable != null).IsEqualTo(string.Equals(key, names[4], StringComparison.Ordinal));
            }

            await RebuildAsync(group, anchor, fence, cache, token);
            var image = new RangeGroupImage(Cluster, A, 1, fence.Position, [Left], [new RangeRejectionFloor(0, Left.End, -1)], [], [fence.Encode()])
            {
                Grants = [new RangeGrantState("cache", 1, 20, 10, 10, 0, [])],
            };
            var pin = new RangeBatchPin(image, await group.LeaderLog.GetStatusAsync(token), fence.Position, true, false);
            await using var staged = new MemoryStream();
            await using var full = new MemoryStream();
            var length = await cache.Payload.ExportAsync(fence, () => pin, staged, token, verified);
            _ = await Assert.That(await cache.Payload.ExportAsync(fence, () => pin, full, token)).IsEqualTo(length);
            _ = await Assert.That(staged.ToArray().AsSpan().SequenceEqual(full.ToArray())).IsTrue();
            staged.Position = 0;
            var manifest = await RangeTransferChunks.SendAsync(fence, staged, length, static (_, _, _, _) => ValueTask.CompletedTask, token);
            var activation = new RangeTransferRecord(
                id,
                new HandoffLogPosition(12, 4),
                RangeTransferStep.Activate,
                fence.Position,
                manifest.Count,
                manifest.Digest,
                Seal: new HandoffLogPosition(11, 4),
                Decision: new HandoffLogPosition(20, 5));
            var target = new RecoveryCache(-1);
            _ = await Assert.That(await RangeTransferChunks.CanReuseAsync(manifest, manifest with { Digest = ReplicaTargetStageDigest.Empty }, staged, token)).IsFalse();
            _ = await target.Payload.ActivateAsync(manifest, activation, staged, record => record == activation, token);
            _ = await Assert.That(target.Values.Count).IsEqualTo(2);
            _ = await Assert.That(target.Values[new CacheKey("cache", names[0])].Value.Integer).IsEqualTo(19L);
            _ = await Assert.That(target.Values[new CacheKey("cache", names[4])].Value.Memory.Span.SequenceEqual(Encoding.UTF8.GetBytes(names[4]))).IsTrue();
        }

        private static string LeftKey(string prefix)
        {
            for (var i = 0; i < 128; i++)
            {
                var key = prefix + i.ToString(CultureInfo.InvariantCulture);
                if (RangePartitioner.Hash(key) < Left.End)
                    return key;
            }

            throw new InvalidDataException("Missing test key on the left range.");
        }

        private static async Task RebuildAsync(Group group, HandoffLogPosition anchor, RangeTransferRecord fence, RecoveryCache cache, CancellationToken token)
        {
            // Rebuild the physical inventory from the committed suffix and read the actual image on a fresh target.
            var suffix = await group.LeaderLog.ReadEntriesAsync(anchor.Index + 1, 16, token);
            foreach (var item in suffix.Entries)
            {
                if (item.LogIndex == fence.Position.Index || ReplicaEntryPolicy.IsLeaderNoop(in item))
                    continue;

                var change = new RangeMutationCodec(Cluster, Left, 1).Decode(item.Payload, new HandoffLogPosition(item.LogIndex, item.Term));
                var key = new CacheKey("cache", Encoding.UTF8.GetString(change.KeyPayload.Span));
                if (string.Equals(change.MutationKind, ReplicaAtomicRemove.Kind, StringComparison.Ordinal))
                {
                    foreach (var member in ReplicaAtomicRemove.ReadKeys(in change))
                        cache.Delete(new CacheKey("cache", member), token);
                }
                else if (string.Equals(change.MutationKind, ReplicaMutationKinds.Expire, StringComparison.Ordinal))
                {
                    cache.Delete(key, token);
                }
                else
                {
                    if (change.EvictedKey != null)
                        cache.Delete(new CacheKey("cache", change.EvictedKey), token);
                    _ = ReplicaCacheApplier.Resolve(in change, out var updated, out _);
                    cache.Values[key] = updated!.WithReplicaOrigin(new ReplicaEntryOrigin(A, change.LogIndex));
                }
            }
        }
    }

    private sealed partial class Group
    {
        internal async Task CommitEffectsAsync(string[] keys, bool evict, CancellationToken token)
        {
            var codec = new RangeMutationCodec(Cluster, Left, 1);
            var value = new NodeCacheEntry<StoredValue>(StoredValue.FromInteger(19), Convert.ToInt64(Index) + 1);
            var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000 + Convert.ToInt64(Index));
            var operation = Guid.CreateVersion7(time).ToString("N");
            var write = new ReplicaLogRecord(
                Index + 1,
                Term,
                operation,
                "cache",
                ReplicaOperationFingerprints.Set(operation, "cache", keys[0], value),
                GroupRecordKinds.UserMutation,
                "cache",
                Encoding.UTF8.GetBytes(keys[0]),
                ReplicaMutationKinds.Set,
                ReplicaCacheApplier.EncodeEntry(value),
                ReplicaOutcomeCodec.Applied,
                0,
                time.UtcTicks,
                0)
            { EvictedKey = evict ? keys[1] : null };
            await CommitAsync(codec.Encode(in write), token);
            if (!evict)
                await CommitExpirationAsync(in codec, keys[1], token);

            var pair = ReplicaAtomicRemove.ValidateKeys([keys[2], keys[3]]);
            var payload = ReplicaAtomicRemove.EncodeKeys(pair);
            time = time.AddMilliseconds(2);
            operation = Guid.CreateVersion7(time).ToString("N");
            var remove = new ReplicaLogRecord(
                Index + 1,
                Term,
                operation,
                "cache",
                ReplicaOperationFingerprints.RemoveMany(operation, "cache", pair, payload),
                GroupRecordKinds.UserMutation,
                "cache",
                Encoding.UTF8.GetBytes(pair[0]),
                ReplicaAtomicRemove.Kind,
                payload,
                ReplicaAtomicRemove.EncodeRemoved(2),
                0,
                time.UtcTicks,
                0);
            await CommitAsync(codec.Encode(in remove), token);
        }

        internal async Task<RangeTransferRecord> FreezePrecopyAsync(RangeTransferIdentity id, CancellationToken token)
        {
            var position = new HandoffLogPosition(Index + 1, Term);
            var fence = new RangeTransferRecord(id, position, RangeTransferStep.Freeze, position, 0, ReplicaTargetStageDigest.Empty);
            await AppendAsync(fence, token);
            return fence;
        }

        private Task CommitExpirationAsync(in RangeMutationCodec codec, string key, CancellationToken token)
        {
            var expiration = new ReplicaLogRecord(
                Index + 1,
                Term,
                "expire",
                "cache",
                new byte[] { 2 },
                GroupRecordKinds.Expiration,
                "cache",
                Encoding.UTF8.GetBytes(key),
                ReplicaMutationKinds.Expire,
                default,
                ReplicaOutcomeCodec.NotApplied,
                1,
                0,
                0);
            return CommitAsync(codec.Encode(in expiration), token);
        }
    }
}
