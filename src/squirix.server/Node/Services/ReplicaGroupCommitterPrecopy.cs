using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Takes an exact applied view and commits its retention marker under the same source commit gate.</summary>
internal static class ReplicaGroupCommitterPrecopy
{
    private const int MinimumImageBytes = 64 * 1024;
    private const int HeatSampleEntries = 16;
    private static readonly TimeSpan CaptureBudget = TimeSpan.FromMilliseconds(20);

    extension(ReplicaGroupCommitter source)
    {
        internal async Task<ReplicaTargetStageState?> CommitPrecopyStageAsync(ReplicaTargetStageRecord command, CancellationToken token)
        {
            if (source.Applier.SourceAuthority is not { } authority || source.Election == null ||
                !source.Registry.TryGetLog(source.GroupId, out var log))
                return null;

            await source.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await source.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var guard = await source.Gate.LockAsync(token).ConfigureAwait(false);
            if (!ReplicaGroupCommitterCommits.AuthorizesHandoffStage(source, command, authority))
                return null;

            var (coordinator, factory) = await source.EnsureStartedAsync(true, token).ConfigureAwait(false);
            var status = await log.GetStatusAsync(token).ConfigureAwait(false);
            var before = await log.ReadPrecopyStageAsync(command.Intent.Slot, status.CommitIndex, token).ConfigureAwait(false);
            if (!await CanAppendAsync(log, before, command, token).ConfigureAwait(false))
                return await ReplayAsync(log, before, command, token).ConfigureAwait(false);

            var position = new HandoffLogPosition(source.PeekNextIndex(), source.Tenure!.Term);
            var entry = new FollowerLogEntry(position.Index, position.Term, ReplicaTargetStageCodec.Encode(command with { Position = position }));
            _ = await source.CommitWithPreAppendResyncAsync(coordinator, factory.Rebuild(entry)).ConfigureAwait(false);
            var stage = await log.ReadPrecopyStageAsync(command.Intent.Slot, position.Index, token).ConfigureAwait(false);
            return stage?.LastPosition == position ? stage : null;
        }

        internal async Task<(ReplicaTargetStageRecord Marker, List<byte[]> Items)?> OpenPrecopyAsync(
            Guid cluster, HandoffInterval intent, ILocalCacheOwner<StoredValue> cache, CancellationToken token)
        {
            if (source.Applier.SourceAuthority is not { } authority || source.Election == null ||
                !source.Registry.TryGetLog(source.GroupId, out var log))
                return null;

            await source.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await source.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var guard = await source.Gate.LockAsync(token).ConfigureAwait(false);
            if (CatalogHandoffLoad.ObserveGroup(source) != HandoffPressure.None)
                return null;

            var (coordinator, factory) = await source.EnsureStartedAsync(true, token).ConfigureAwait(false);
            var status = await log.GetStatusAsync(token).ConfigureAwait(false);
            var applied = source.Applier.AppliedIndex;
            if (applied == 0 || applied != status.CommitIndex || source.PeekNextIndex() != applied + 1 ||
                !log.Idempotency.OutcomesRebuilt || log.Idempotency.HasUnresolvedThrough(applied))
                return null;

            var anchor = new HandoffLogPosition(applied, await log.GetTermAtAsync(applied, token).ConfigureAwait(false));
            var marker = new ReplicaTargetStageRecord(
                1, cluster, new HandoffLogPosition(applied + 1, source.Tenure!.Term), ReplicaTargetStageAction.BeginPrecopy, intent, anchor, SourceImage: true);
            if (!marker.HasShape() || !ReplicaGroupCommitterCommits.AuthorizesHandoffStage(source, marker, authority) ||
                await log.ReadPrecopyStageAsync(intent.Slot, applied, token).ConfigureAwait(false) != null)
                return null;

            var items = await CaptureWithBudgetAsync(cache, log, marker, source.BudgetTimeProvider, token).ConfigureAwait(false);
            if (items == null)
                return null;

            var entry = new FollowerLogEntry(marker.Position.Index, marker.Position.Term, ReplicaTargetStageCodec.Encode(marker));
            _ = await source.CommitWithPreAppendResyncAsync(coordinator, factory.Rebuild(entry)).ConfigureAwait(false);
            var retained = await log.ReadPrecopyStageAsync(intent.Slot, marker.Position.Index, token).ConfigureAwait(false);
            return retained?.LastPosition == marker.Position ? (marker, items) : null;
        }
    }

    private static async Task<bool> CanAppendAsync(
        IFollowerLog log, ReplicaTargetStageState? before, ReplicaTargetStageRecord command, CancellationToken token)
    {
        return command.Action == ReplicaTargetStageAction.BeginPrecopy
            ? before == null
            : before is { Ready: null } && before.Intent == command.Intent && before.SourceFreeze == command.SourceFreeze &&
              before.ChunkCount == command.Sequence && await CanContinueAsync(log, before, command, token).ConfigureAwait(false);
    }

    private static async Task<bool> CanContinueAsync(
        IFollowerLog log, ReplicaTargetStageState before, ReplicaTargetStageRecord command, CancellationToken token) =>
        command.CarriesChunk
            ? before.ChunkCount < HandoffPrecopy.MaximumChunks && command.Payload.Length <= HandoffPrecopy.MaximumBytes - before.PrecopyBytes
            : await ReplicaGroupCommitterCommits.ValidateHandoffSealAsync(log, before, command, token).ConfigureAwait(false);

    private static Task<ReplicaTargetStageState?> ReplayAsync(
        IFollowerLog log, ReplicaTargetStageState? before, ReplicaTargetStageRecord command, CancellationToken token)
    {
        if (command.CarriesChunk)
            return ReplicaGroupCommitterCommits.ReplayHandoffChunkAsync(log, before, command, token);

        var matches = before?.Intent == command.Intent && before.SourceFreeze == command.SourceFreeze &&
            (command.Action == ReplicaTargetStageAction.BeginPrecopy ||
             (before.Ready != null && before.ChunkCount == command.Sequence && string.Equals(before.Digest, command.Digest, StringComparison.Ordinal)));
        return Task.FromResult(matches ? before : null);
    }

    private static async Task<List<byte[]>?> CaptureWithBudgetAsync(
        ILocalCacheOwner<StoredValue> cache, IFollowerLog log, ReplicaTargetStageRecord marker, TimeProvider clock, CancellationToken token)
    {
        using var deadline = new CancellationTokenSource(CaptureBudget, clock);
        using var capture = CancellationTokenSource.CreateLinkedTokenSource(deadline.Token, token);
        try
        {
            return await CaptureItemsAsync(cache, log, marker, capture.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (deadline.IsCancellationRequested && !token.IsCancellationRequested)
        {
            return null;
        }
    }

    private static async Task<List<byte[]>?> CaptureItemsAsync(
        ILocalCacheOwner<StoredValue> cache, IFollowerLog log, ReplicaTargetStageRecord marker, CancellationToken token)
    {
        var items = new List<byte[]>();
        var budget = (Bytes: HandoffPrecopy.MaximumBytes, Chunks: HandoffPrecopy.MaximumChunks);
        await foreach (var entry in ReplicaSourceImageCopy.EnumerateImageEntriesAsync(cache, marker.Intent, token).ConfigureAwait(false))
        {
            var item = new ReplicaHandoffImageItem(entry);
            if (!Append(items, in item, ref budget))
                return null;
        }

        var anchor = marker.SourceFreeze!.Value;
        foreach (var outcome in log.Idempotency.ExportResolved(out _, anchor.Index, marker.Intent.Slot))
        {
            token.ThrowIfCancellationRequested();
            if (outcome.RoutingKey.IsEmpty || !HandoffInterval.Contains(marker.Intent, outcome.OperationScope, outcome.RoutingKey.Span))
                continue;

            var item = new ReplicaHandoffImageItem(Outcome: outcome);
            if (!Append(items, in item, ref budget))
                return null;
        }

        var bytes = HandoffPrecopy.MaximumBytes - budget.Bytes;
        return bytes >= MinimumImageBytes && await RecentlyWrittenAsync(log, marker.Intent, anchor.Index, token).ConfigureAwait(false)
            ? items
            : null;
    }

    private static async Task<bool> RecentlyWrittenAsync(IFollowerLog log, HandoffInterval interval, ulong applied, CancellationToken token)
    {
        var count = int.CreateChecked(Math.Min(applied, HeatSampleEntries));
        var sample = await log.ReadEntriesAsync(applied - ulong.CreateChecked(count) + 1, count, token, HandoffPrecopy.MaximumBytes).ConfigureAwait(false);
        var writes = 0;
        foreach (var entry in sample.Entries)
        {
            if (!ReplicaEntryPolicy.IsControlRecord(entry.PayloadSpan) &&
                ReplicaLogCodec.DecodeBorrowed(entry.Payload) is { } record &&
                HandoffInterval.Contains(interval, record.CacheName, record.KeyPayload.Span) &&
                (ReplicaCacheApplier.ResolveShape(in record) is ReplicaEffectKind.Upsert or ReplicaEffectKind.Delete or ReplicaEffectKind.DeleteMany) &&
                ++writes >= 2)
                return true;
        }

        return false;
    }

    private static bool Append(List<byte[]> items, in ReplicaHandoffImageItem item, ref (int Bytes, int Chunks) budget)
    {
        var size = ReplicaHandoffImageCodec.MeasureBytes(in item);
        if (size > budget.Bytes)
            return false;

        var bytes = ReplicaHandoffImageCodec.Encode(in item);
        var chunks = (bytes.Length + ReplicaTargetStageRecord.MaximumChunkBytes - 1) / ReplicaTargetStageRecord.MaximumChunkBytes;
        if (bytes.Length > budget.Bytes || chunks > budget.Chunks)
            return false;

        budget.Bytes -= bytes.Length;
        budget.Chunks -= chunks;
        items.Add(bytes);
        return true;
    }
}
