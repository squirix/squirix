using System;
using System.Collections.Generic;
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

namespace Squirix.Server.Node.Services;

/// <summary>Applies an exact committed target image while the interval is still fenced from clients.</summary>
internal sealed class ReplicaTargetActivation
{
    private readonly ILogicalNamespacedCache<StoredValue> _local;
    private readonly ILocalCacheSnapshotReader<StoredValue> _snapshot;
    private readonly Func<string, ulong?> _sourceApplied;

    internal ReplicaTargetActivation(ILogicalNamespacedCache<StoredValue> local, ILocalCacheSnapshotReader<StoredValue> snapshot, Func<string, ulong?> sourceApplied)
    {
        _local = local;
        _snapshot = snapshot;
        _sourceApplied = sourceApplied;
    }

    internal static GroupIdempotencyRecord AtTarget(in GroupIdempotencyRecord source, HandoffLogPosition target) =>
        source with { LogIndex = target.Index, Term = target.Term };

    internal async Task ApplyAsync(IFollowerLog log, ReplicaTargetStageRecord command, CancellationToken token)
    {
        var stage = await log.ReadTargetStageAsync(command.Intent.Slot, command.Position.Index - 1, token).ConfigureAwait(false);
        if (stage?.AcceptsActivation(command) != true)
            return;

        var collocatedSource = _sourceApplied(command.Intent.Source.ToString("N"));
        if (collocatedSource < command.SourceFreeze!.Value.Index)
            throw new InvalidOperationException("The collocated source has not yet applied the freeze.");

        var keys = new HashSet<(string Cache, string Key)>();
        var reader = new ReplicaHandoffImageReader(log, stage);
        while (await reader.ReadAsync(token).ConfigureAwait(false) is { } item)
        {
            if (item.Entry is { } entry)
            {
                var key = Encoding.UTF8.GetString(entry.Key.Span);
                await WriteAsync(entry, key, new ReplicaEntryOrigin(command.Intent.Target, command.Position.Index), token).ConfigureAwait(false);
                _ = keys.Add((entry.CacheName, key));
            }
            else if (item.Outcome is { } outcome && log.Idempotency.OutcomesRebuilt)
            {
                var restored = AtTarget(in outcome, command.Position);
                log.Idempotency.RecordCommittedOutcome(in restored);
            }
        }

        await RemoveAbsentAsync(command.Intent, keys, token).ConfigureAwait(false);
    }

    private async Task WriteAsync(ReplicaStateEntry entry, string key, ReplicaEntryOrigin origin, CancellationToken token)
    {
        if (!JournalEntryPayload.TryDecodeWithDeadline<StoredValue>(entry.Payload.Span, entry.ExpiresUtcTicks, out var restored, out _) || restored == null)
            throw new InvalidDataException("A staged handoff entry is not a readable cache value.");

        await ReplicaCacheApplier.SetReplicaEntryAsync(_local, string.Empty, entry.CacheName, key, restored.WithReplicaOrigin(in origin), null, token).ConfigureAwait(false);
    }

    private async Task RemoveAbsentAsync(HandoffInterval interval, HashSet<(string Cache, string Key)> keys, CancellationToken token)
    {
        await foreach (var key in _snapshot.EnumerateLiveKeysAsync(token).ConfigureAwait(false))
        {
            if (!keys.Contains((key.Namespace, key.Key)) && HandoffInterval.Contains(interval, key.Namespace, Encoding.UTF8.GetBytes(key.Key)))
                _ = await ReplicaCacheApplier.RemoveReplicaAsync(_local, string.Empty, key.Namespace, key.Key, token).ConfigureAwait(false);
        }
    }
}
