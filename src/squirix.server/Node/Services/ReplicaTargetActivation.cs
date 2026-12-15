using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Applies an exact committed target image while the interval is still fenced from clients.</summary>
internal sealed class ReplicaTargetActivation
{
    private readonly ILogicalNamespacedCache<StoredValue> _local;
    private readonly ILocalCacheSnapshotReader<StoredValue> _snapshot;
    private readonly Func<string, ulong?> _sourceApplied;
    private readonly ISlotEpochAuthority _epochs;

    internal ReplicaTargetActivation(
        ILogicalNamespacedCache<StoredValue> local,
        ILocalCacheSnapshotReader<StoredValue> snapshot,
        Func<string, ulong?> sourceApplied,
        ISlotEpochAuthority epochs)
    {
        _local = local;
        _snapshot = snapshot;
        _sourceApplied = sourceApplied;
        _epochs = epochs;
    }

    internal Func<string, ulong, CancellationToken, Task>? PersistSource { get; init; }

    internal Func<CancellationToken, ValueTask>? ItemApplied { get; set; }

    internal static GroupIdempotencyRecord AtTarget(in GroupIdempotencyRecord source, HandoffLogPosition target) =>
        source with { LogIndex = target.Index, Term = target.Term };

    internal async Task ApplyAsync(
        IFollowerLog log, ReplicaTargetStageRecord command, ImmutableArray<ReplicaSourceHandoffRecord> retirements, CancellationToken token)
    {
        var stage = await log.ReadTargetStageAsync(command.Intent.Slot, command.Position.Index - 1, token).ConfigureAwait(false);
        if (stage?.AcceptsActivation(command) != true)
            return;

        await PersistFreezeAsync(command, token).ConfigureAwait(false);
        if (stage.ChunkCount == 0)
        {
            await RemoveAbsentAsync(command, null, retirements, token).ConfigureAwait(false);
            return;
        }

        var keys = new HashSet<(string Cache, string Key)>();
        var reader = new ReplicaHandoffImageReader(log, stage);
        var observe = ItemApplied;
        while (await reader.ReadAsync(token).ConfigureAwait(false) is { } item)
        {
            if (item.Entry is { } entry)
            {
                // A later reverse handoff may already have restored newer values into this same local cache.
                if (ReplicaSourceRetirement.RetiredDuringRecovery(retirements, command.Position.Index, entry.CacheName, entry.Key.Span))
                    continue;

                var key = Encoding.UTF8.GetString(entry.Key.Span);
                if (!CanApply(command, entry.CacheName, key))
                    continue;

                await WriteAsync(entry, key, new ReplicaEntryOrigin(command.Intent.Target, command.Position.Index), token).ConfigureAwait(false);
                _ = keys.Add((entry.CacheName, key));
            }
            else
            {
                RestoreMetadata(log, in item, command);
            }

            if (observe != null)
                await observe(token).ConfigureAwait(false);
        }

        await RemoveAbsentAsync(command, keys, retirements, token).ConfigureAwait(false);
    }

    private static void RestoreMetadata(IFollowerLog log, in ReplicaHandoffImageItem item, ReplicaTargetStageRecord command)
    {
        if (item.Floor is { } floor)
        {
            log.Idempotency.Floors.Advance(command.Intent.Slot, floor);
        }
        else if (item.Outcome is { } outcome && log.Idempotency.OutcomesRebuilt)
        {
            var restored = AtTarget(in outcome, command.Position);
            log.Idempotency.RecordCommittedOutcome(in restored);
        }
    }

    private async Task PersistFreezeAsync(ReplicaTargetStageRecord command, CancellationToken token)
    {
        var source = command.Intent.Source.ToString("N");
        if (_sourceApplied(source) is { } applied)
        {
            var freeze = command.SourceFreeze!.Value.Index;
            if (applied < freeze || PersistSource == null)
                throw new InvalidOperationException("The collocated source cannot persist the applied freeze.");

            // Otherwise source replay could overwrite a durable activation before retirement removes the old origin.
            await PersistSource(source, freeze, token).ConfigureAwait(false);
        }
        else if (_epochs.IsSourceAssignedLocally(command.Intent.Source, command.ActivationDecisionIndex) != false)
        {
            // Groups open independently. A late source replay could overwrite this activation before retirement.
            throw new ReplicaUnseededException("Activation is waiting for source placement or local source recovery.");
        }
    }

    private bool CanApply(ReplicaTargetStageRecord command, string cache, string key) =>
        !_epochs.IsPublishedSource(command.Intent.Target, command.Position.Index, cache, key) &&
        (_epochs.CanApplyActivation(command.Intent, command.ActivationDecisionIndex, cache, key) ??
         ThrowHelper.Throw<bool>(new ReplicaUnseededException("Activation replay is waiting for the committed catalog decision.")));

    private async Task WriteAsync(ReplicaStateEntry entry, string key, ReplicaEntryOrigin origin, CancellationToken token)
    {
        if (!JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(entry.Payload.Span, entry.ExpiresUtcTicks, out var restored, out _) || restored == null)
            throw new InvalidDataException("A staged handoff entry is not a readable cache value.");

        await ReplicaCacheApplier.SetReplicaEntryAsync(_local, string.Empty, entry.CacheName, key, restored.MoveToReplica(in origin), null, token).ConfigureAwait(false);
    }

    private async Task RemoveAbsentAsync(
        ReplicaTargetStageRecord command,
        HashSet<(string Cache, string Key)>? keys,
        ImmutableArray<ReplicaSourceHandoffRecord> retirements,
        CancellationToken token)
    {
        await foreach (var key in HandoffSlotKeys.EnumerateAsync(_snapshot, command.Intent.Slot, token).ConfigureAwait(false))
        {
            if (keys?.Contains((key.Namespace, key.Key)) == true)
                continue;

            var bytes = Encoding.UTF8.GetBytes(key.Key);
            if (HandoffInterval.Contains(command.Intent, key.Namespace, bytes) &&
                !ReplicaSourceRetirement.RetiredDuringRecovery(retirements, command.Position.Index, key.Namespace, bytes) &&
                CanApply(command, key.Namespace, key.Key))
                _ = await ReplicaCacheApplier.RemoveReplicaAsync(_local, string.Empty, key.Namespace, key.Key, token).ConfigureAwait(false);
        }
    }
}
