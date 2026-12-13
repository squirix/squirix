using System;
using System.Collections.Generic;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Persists an exact source image before transferring its bytes to the target log.</summary>
internal sealed class ReplicaSourceImageCopy
{
    private const long MaximumImageBytes = 128 * 1024 * 1024;

    private static readonly HandoffBoundary EmptySlotSplit = HandoffBoundary.FromKey(ServerCacheNames.DefaultNamespace, "m"u8);

    private readonly ILocalCacheOwner<StoredValue> _local;
    private readonly CatalogHandoffEvents _events;

    internal ReplicaSourceImageCopy(ILocalCacheOwner<StoredValue> local, CatalogHandoffEvents events)
    {
        _local = local;
        _events = events;
    }

    internal static async Task<ReplicaTargetStageState?> CopyAsync(
        IFollowerLog source, ReplicaTargetStageState image, ReplicaGroupCommitter target, Guid cluster, CancellationToken token)
    {
        if (image.Ready == null || image.IsTerminal || !Guid.TryParseExact(source.GroupId, "N", out var sourceGroup) ||
            sourceGroup != image.Intent.Source || !target.Registry.TryGetLog(target.GroupId, out var targetLog))
            return null;

        var prior = await ReadStageAsync(targetLog, image.Intent.Slot, token).ConfigureAwait(false);
        if (prior?.Intent != image.Intent || prior.IsTerminal)
            prior = null;

        if (prior != null && prior.SourceFreeze != image.SourceFreeze)
            return null;

        if (prior?.Ready != null)
            return prior.ChunkCount == image.ChunkCount && string.Equals(prior.Digest, image.Digest, StringComparison.Ordinal) ? prior : null;

        var copied = prior?.ChunkCount ?? 0;
        if (copied > image.ChunkCount || !await MatchesPrefixAsync(source, image, copied, prior?.Digest, token).ConfigureAwait(false))
            return null;

        var chunk = new ReplicaTargetStageRecord(1, cluster, default, ReplicaTargetStageAction.Chunk, image.Intent, image.SourceFreeze);
        for (; copied < image.ChunkCount; copied++)
        {
            var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(source, image, copied, token).ConfigureAwait(false);
            if (await target.CommitTargetStageAsync(chunk with { Sequence = copied, Payload = bytes }, token).ConfigureAwait(false) == null)
                return null;
        }

        return await target.CommitTargetStageAsync(
            chunk with { Action = ReplicaTargetStageAction.Seal, Sequence = image.ChunkCount, Digest = image.Digest }, token).ConfigureAwait(false);
    }

    internal static Task<ReplicaTargetStageState?> ReleaseAsync(
        ReplicaGroupCommitter source, ReplicaTargetStageState image, Guid cluster, ulong decision, CancellationToken token)
    {
        var release = new ReplicaTargetStageRecord(
            1,
            cluster,
            default,
            ReplicaTargetStageAction.ReleaseSource,
            image.Intent,
            image.SourceFreeze,
            image.ChunkCount,
            Digest: image.Digest,
            ActivationDecisionIndex: decision,
            SealedAt: image.Ready);
        return source.CommitSourceImageAsync(release, token);
    }

    internal static async IAsyncEnumerable<ReplicaStateEntry> EnumerateImageEntriesAsync(
        ILocalCacheOwner<StoredValue> cache, HandoffInterval interval, [EnumeratorCancellation] CancellationToken token)
    {
        await foreach (var (key, entry) in cache.Inventory.EnumerateSlotAsync(interval.Slot, token).ConfigureAwait(false))
        {
            var keyBytes = Encoding.UTF8.GetBytes(key.Key);
            if (HandoffInterval.Contains(interval, key.Namespace, keyBytes))
                yield return new ReplicaStateEntry(key.Namespace, keyBytes, ReplicaCacheApplier.EncodeEntry(entry), entry.ExpiresUtc?.Ticks ?? 0);
        }
    }

    internal static async Task<ReplicaPrecopyReplay?> LoadPrecopyAsync(
        ReplicaGroupCommitter source, ReplicaSourceHandoffRecord fence, CancellationToken token)
    {
        if (!HasAppliedFence(source, fence) || !source.Registry.TryGetLog(source.GroupId, out var log))
            return null;

        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        var candidate = await log.ReadPrecopyStageAsync(fence.Intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
        return candidate == null
            ? null
            : await ReplicaPrecopyReplay.RecoverAsync(log, candidate, fence, source.Applier.AppliedIndex, token).ConfigureAwait(false);
    }

    internal async Task<HandoffBoundary?> PlanUpperAsync(
        IFollowerLog log, HandoffInterval remaining, CancellationToken token, int maximumKeys = HandoffFields.MaximumPlannedKeys, int byteBudget = ReplicaTransferOptions.EntryBatchTargetBytes)
    {
        ArgumentOutOfRangeException.ThrowIfLessThan(maximumKeys, 1);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(maximumKeys, HandoffFields.MaximumPlannedKeys);
        ArgumentOutOfRangeException.ThrowIfLessThan(byteBudget, HandoffFields.ImageChunkBytes);
        ArgumentOutOfRangeException.ThrowIfGreaterThan(byteBudget, ReplicaTransferOptions.EntryBatchTargetBytes);
        var next = new SortedList<HandoffBoundary, long>(Comparer<HandoffBoundary>.Create(HandoffBoundary.Compare));
        await foreach (var (key, entry) in _local.Inventory.EnumerateSlotAsync(remaining.Slot, token).ConfigureAwait(false))
        {
            var keyBytes = Encoding.UTF8.GetBytes(key.Key);
            if (!HandoffInterval.Contains(remaining, key.Namespace, keyBytes))
                continue;

            long bytes = PreparedJournalEntryBase.MeasureEncodedLength(entry);
            bytes += keyBytes.Length + Encoding.UTF8.GetByteCount(key.Namespace) + ReplicaTransferOptions.EntryFramingBytes;
            AddCandidate(next, HandoffBoundary.FromKey(key.Namespace, keyBytes), bytes, maximumKeys);
        }

        foreach (var outcome in log.Idempotency.ExportResolved(out _, slot: remaining.Slot))
        {
            if (outcome.RoutingKey.IsEmpty || !HandoffInterval.Contains(remaining, outcome.OperationScope, outcome.RoutingKey.Span))
                continue;

            var item = new ReplicaHandoffImageItem(Outcome: outcome);
            var key = HandoffBoundary.FromKey(outcome.OperationScope, outcome.RoutingKey.Span);
            AddCandidate(next, key, ReplicaHandoffImageCodec.MeasureBytes(in item), maximumKeys);
        }

        return ChooseUpper(next, remaining.Lower, maximumKeys, byteBudget);
    }

    internal async Task<ReplicaTargetStageState?> CaptureEmptyAsync(
        ReplicaGroupCommitter source, ReplicaSourceHandoffRecord freeze, CancellationToken token)
    {
        if (!HasAppliedFence(source, freeze) || !source.Registry.TryGetLog(source.GroupId, out var log))
            return null;

        var previous = await ReadStageAsync(log, freeze.Intent.Slot, token).ConfigureAwait(false);
        if (previous?.Intent == freeze.Intent)
        {
            var matches = previous is { IsTerminal: false, ChunkCount: 0, Ready: not null } &&
                previous.SourceFreeze == freeze.Position && EmptyHandoffCertificate.HasEmptyDigest(previous.Digest);
            return matches ? previous : null;
        }

        var seal = await EmptyHandoffCertificate.ProposeAsync(_local, log, freeze, source.Applier.AppliedIndex, token).ConfigureAwait(false);
        if (seal == null)
            return null;

        var image = await source.CommitSourceImageAsync(seal, token).ConfigureAwait(false);
        if (image?.Ready != null)
            _events.Observe(freeze.Intent, "image");

        return image;
    }

    internal async Task<ReplicaTargetStageState?> CaptureAsync(
        ReplicaGroupCommitter source, ReplicaSourceHandoffRecord freeze, CancellationToken token, ReplicaPrecopyReplay? replay = null)
    {
        if (!HasAppliedFence(source, freeze) || !source.Registry.TryGetLog(source.GroupId, out var log))
            return null;

        var previous = await ReadStageAsync(log, freeze.Intent.Slot, token).ConfigureAwait(false);
        if (previous?.Intent == freeze.Intent)
            return previous is { IsTerminal: false, Ready: not null } && previous.SourceFreeze == freeze.Position ? previous : null;

        var chunk = new ReplicaTargetStageRecord(1, freeze.ClusterId, default, ReplicaTargetStageAction.Chunk, freeze.Intent, freeze.Position);
        var writer = new Writer(source, chunk, replay != null);
        var entries = replay == null ? EnumerateImageEntriesAsync(_local, freeze.Intent, token) : replay.AtFenceAsync(_local, token);
        if (!CanCaptureOutcomes(log, freeze.Position.Index) ||
            !await CaptureEntriesAsync(entries, writer, token).ConfigureAwait(false) ||
            !await CaptureOutcomesAsync(log, freeze, writer, token).ConfigureAwait(false))
            return null;

        var image = await writer.SealAsync(token).ConfigureAwait(false);
        if (image?.Ready != null)
            _events.Observe(freeze.Intent, "image", writer.Keys, writer.Bytes);

        return image;
    }

    internal async Task<ReplicaTargetStageState?> PrecopyAsync(
        ReplicaGroupCommitter source, Guid cluster, HandoffInterval intent, CancellationToken token)
    {
        if (source.Applier.SourceAuthority?.Read(intent.Slot)?.Frozen != null ||
            !source.Registry.TryGetLog(source.GroupId, out var log))
            return null;

        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        var prior = await log.ReadPrecopyStageAsync(intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
        if (prior != null)
            return prior.Intent == intent && prior.Ready is { } ready && ready.Index <= source.Applier.AppliedIndex ? prior : null;

        var capture = await source.OpenPrecopyAsync(cluster, intent, _local, token).ConfigureAwait(false);
        if (capture == null)
            return null;

        var (marker, items) = capture.Value;
        var writer = new Writer(source, marker with { Action = ReplicaTargetStageAction.PrecopyChunk }, true);
        foreach (var item in items)
        {
            if (!await writer.AppendAsync(item, token).ConfigureAwait(false))
                return null;
        }

        return await writer.SealAsync(token).ConfigureAwait(false);
    }

    private static bool CanCaptureOutcomes(IFollowerLog log, ulong barrier) =>
        log.Idempotency.OutcomesRebuilt && !log.Idempotency.HasUnresolvedThrough(barrier);

    private static async Task<bool> CaptureOutcomesAsync(
        IFollowerLog log, ReplicaSourceHandoffRecord freeze, Writer writer, CancellationToken token)
    {
        foreach (var outcome in log.Idempotency.ExportResolved(out _, freeze.Position.Index, freeze.Intent.Slot))
        {
            if (!outcome.RoutingKey.IsEmpty && HandoffInterval.Contains(freeze.Intent, outcome.OperationScope, outcome.RoutingKey.Span))
            {
                var item = new ReplicaHandoffImageItem(Outcome: outcome);
                if (!await writer.AppendAsync(ReplicaHandoffImageCodec.Encode(in item), token).ConfigureAwait(false))
                    return false;
            }
        }

        var floor = log.Idempotency.Floors.Read(freeze.Intent.Slot);
        if (floor < 0)
            return true;

        var fence = new ReplicaHandoffImageItem(Floor: floor);
        return await writer.AppendAsync(ReplicaHandoffImageCodec.Encode(in fence), token).ConfigureAwait(false);
    }

    private static bool HasAppliedFence(ReplicaGroupCommitter source, ReplicaSourceHandoffRecord freeze) =>
        source.Applier.AppliedIndex >= freeze.Position.Index &&
        source.Applier.SourceAuthority?.Read(freeze.Intent.Slot)?.Frozen is { } active && active.Intent == freeze.Intent &&
        active.Position == freeze.Position;

    private static void AddCandidate(SortedList<HandoffBoundary, long> next, HandoffBoundary key, long bytes, int maximumKeys)
    {
        _ = next.TryGetValue(key, out var retained);
        next[key] = retained + bytes;
        if (next.Count > maximumKeys + 1)
            next.RemoveAt(next.Count - 1);
    }

    private static HandoffBoundary? ChooseUpper(SortedList<HandoffBoundary, long> next, HandoffBoundary? lower, int maximumKeys, int byteBudget)
    {
        var bytes = 0L;
        for (var i = 0; i < next.Count; i++)
        {
            bytes += next.Values[i];
            if (i == maximumKeys || (i > 0 && bytes > byteBudget))
                return next.Keys[i];
        }

        // Even an empty slot admits new keys. Split the first interval and let the next plan finish the suffix.
        return next.Count switch
        {
            _ when lower != null => null,
            > 1 => next.Keys[next.Count / 2],
            1 => EmptySlotSplit with { Namespace = next.Keys[0].Namespace },
            _ => EmptySlotSplit,
        };
    }

    private static async Task<ReplicaTargetStageState?> ReadStageAsync(IFollowerLog log, int slot, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        return await log.ReadTargetStageAsync(slot, status.CommitIndex, token).ConfigureAwait(false);
    }

    private static async Task<bool> MatchesPrefixAsync(
        IFollowerLog source, ReplicaTargetStageState image, int chunks, string? expected, CancellationToken token)
    {
        var digest = ReplicaTargetStageDigest.Empty;
        for (var index = 0; index < chunks; index++)
        {
            var bytes = await ReplicaHandoffImageReader.ReadChunkAsync(source, image, index, token).ConfigureAwait(false);
            digest = ReplicaTargetStageDigest.Extend(digest, ReplicaTargetStageDigest.Hash(bytes.Span));
        }

        return (chunks == 0 && expected == null) || string.Equals(digest, expected, StringComparison.Ordinal);
    }

    private static async Task<bool> CaptureEntriesAsync(IAsyncEnumerable<ReplicaStateEntry> entries, Writer writer, CancellationToken token)
    {
        await foreach (var state in entries.WithCancellation(token).ConfigureAwait(false))
        {
            var item = new ReplicaHandoffImageItem(state);
            if (!await writer.AppendAsync(ReplicaHandoffImageCodec.Encode(in item), token).ConfigureAwait(false))
                return false;

            writer.Keys++;
        }

        return true;
    }

    private sealed class Writer
    {
        private readonly ReplicaGroupCommitter _source;
        private readonly ReplicaTargetStageRecord _chunk;
        private readonly bool _isolatedItems;
        private string _digest = ReplicaTargetStageDigest.Empty;
        private byte[]? _buffer;
        private int _buffered;
        private int _sequence;
        private long _bytes;

        internal Writer(ReplicaGroupCommitter source, ReplicaTargetStageRecord chunk, bool isolatedItems)
        {
            _source = source;
            _chunk = chunk;
            _isolatedItems = isolatedItems;
        }

        internal int Keys { get; set; }

        internal long Bytes => _bytes;

        internal async Task<bool> AppendAsync(ReadOnlyMemory<byte> bytes, CancellationToken token)
        {
            if (bytes.Length > MaximumImageBytes - _bytes)
                return false;

            _bytes += bytes.Length;
            var buffer = _buffer ??= GC.AllocateUninitializedArray<byte>(ReplicaTargetStageRecord.MaximumChunkBytes);
            while (!bytes.IsEmpty)
            {
                var length = Math.Min(bytes.Length, buffer.Length - _buffered);
                bytes[..length].CopyTo(buffer.AsMemory(_buffered, length));
                _buffered += length;
                bytes = bytes[length..];
                if (_buffered == buffer.Length && !await FlushAsync(token).ConfigureAwait(false))
                    return false;
            }

            return !_isolatedItems || await FlushAsync(token).ConfigureAwait(false);
        }

        internal async Task<ReplicaTargetStageState?> SealAsync(CancellationToken token)
        {
            var action = _chunk.IsPrecopy ? ReplicaTargetStageAction.PrecopySeal : ReplicaTargetStageAction.Seal;
            return await FlushAsync(token).ConfigureAwait(false)
                ? await _source.CommitSourceImageAsync(
                        _chunk with { Action = action, Sequence = _sequence, Digest = _digest }, token)
                    .ConfigureAwait(false)
                : null;
        }

        private async Task<bool> FlushAsync(CancellationToken token)
        {
            if (_buffered == 0)
                return true;

            var chunk = _chunk with { Sequence = _sequence, Payload = _buffer.AsMemory(0, _buffered) };
            var result = await _source.CommitSourceImageAsync(chunk, token).ConfigureAwait(false);
            if (result == null)
                return false;

            _digest = result.Digest;
            _sequence++;
            _buffered = 0;
            return true;
        }
    }
}
