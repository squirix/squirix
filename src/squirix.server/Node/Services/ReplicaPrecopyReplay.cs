using System.Collections.Frozen;
using System.Collections.Generic;
using System.IO;
using System.Runtime.CompilerServices;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.LocalCache;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Coalesces an exact committed suffix into affected keys and reads their authoritative state at the fence.</summary>
internal sealed class ReplicaPrecopyReplay
{
    private readonly FrozenSet<CacheKey> _changed;
    private readonly List<ReplicaStateEntry> _unchanged;

    private ReplicaPrecopyReplay(HashSet<CacheKey> changed, List<ReplicaStateEntry> unchanged)
    {
        _changed = changed.ToFrozenSet();
        _unchanged = unchanged;
    }

    internal static async Task<ReplicaPrecopyReplay?> RecoverAsync(
        IFollowerLog log, ReplicaTargetStageState candidate, ReplicaSourceHandoffRecord fence, ulong applied, CancellationToken token)
    {
        var coverage = await HandoffPrecopy.ReadCoveredAsync(log, candidate, fence, applied, token).ConfigureAwait(false);
        if (coverage == null)
            return null;

        var changed = new HashSet<CacheKey>();
        foreach (var entry in coverage)
        {
            if (!CollectChanges(changed, fence.Intent, in entry))
                return null;
        }

        var unchanged = new List<ReplicaStateEntry>();
        var reader = new ReplicaHandoffImageReader(log, candidate);
        try
        {
            while (await reader.ReadAsync(token).ConfigureAwait(false) is { } item)
            {
                if (item.Entry is { } entry && !changed.Contains(new CacheKey(entry.CacheName, Encoding.UTF8.GetString(entry.Key.Span))))
                    unchanged.Add(entry);
            }
        }
        catch (InvalidDataException)
        {
            // Retention may have expired during the read. Any other invalid retained record is a hard failure.
            var status = await log.GetStatusAsync(token).ConfigureAwait(false);
            if (HandoffPrecopy.WithinRetention(candidate.FirstIndex, status.CommitIndex))
                throw;

            return null;
        }

        return new ReplicaPrecopyReplay(changed, unchanged);
    }

    internal async IAsyncEnumerable<ReplicaStateEntry> AtFenceAsync(
        PhysicalCache<StoredValue> cache, [EnumeratorCancellation] CancellationToken token)
    {
        for (var i = 0; i < _unchanged.Count; i++)
        {
            token.ThrowIfCancellationRequested();
            yield return _unchanged[i];
        }

        // A single read per affected key coalesces overwrites, deletes, expiration, CAS and atomic removals.
        foreach (var key in _changed)
        {
            token.ThrowIfCancellationRequested();
            if (cache.Reader.TryRead(key, false, out var current))
            {
                var entry = current.ToEntry();
                yield return new ReplicaStateEntry(key.Namespace, Encoding.UTF8.GetBytes(key.Key), ReplicaCacheApplier.EncodeEntry(entry), entry.ExpiresUtc?.Ticks ?? 0);
            }
        }

        await Task.CompletedTask.ConfigureAwait(false);
    }

    private static bool CollectChanges(HashSet<CacheKey> changed, HandoffInterval interval, in FollowerLogEntry entry)
    {
        if (ReplicaTargetStageCodec.HasMarker(entry.PayloadSpan))
        {
            return ReplicaTargetStageCodec.TryDecode(entry.PayloadSpan, entry.LogIndex, entry.Term, out var stage) &&
                (stage.Action != ReplicaTargetStageAction.Activate || stage.Intent.Slot != interval.Slot);
        }

        if (ReplicaSourceHandoffCodec.HasMarker(entry.PayloadSpan))
        {
            return ReplicaSourceHandoffCodec.TryDecode(entry.PayloadSpan, entry.LogIndex, entry.Term, out var source) &&
                (source.Action != ReplicaSourceHandoffAction.Retire || source.Intent.Slot != interval.Slot);
        }

        if (ReplicaEntryPolicy.IsControlRecord(entry.PayloadSpan))
            return true;

        if (ReplicaLogCodec.DecodeBorrowed(entry.Payload) is not { } record || record.LogIndex != entry.LogIndex || record.Term != entry.Term)
            return false;

        RecordEffect(changed, interval, in record);
        return changed.Count <= HandoffPrecopy.MaximumEntries;
    }

    private static void RecordEffect(HashSet<CacheKey> changed, HandoffInterval interval, in ReplicaLogRecord record)
    {
        switch (ReplicaCacheApplier.ResolveShape(in record))
        {
            case ReplicaEffectKind.Upsert:
                if (record.EvictedKey is { } victim)
                    Add(changed, interval, record.CacheName, Encoding.UTF8.GetBytes(victim));
                Add(changed, interval, record.CacheName, record.KeyPayload.Span);
                break;
            case ReplicaEffectKind.Delete:
                Add(changed, interval, record.CacheName, record.KeyPayload.Span);
                break;
            case ReplicaEffectKind.DeleteMany:
                foreach (var key in ReplicaAtomicRemove.ReadKeys(in record))
                    Add(changed, interval, record.CacheName, Encoding.UTF8.GetBytes(key));
                break;
            case ReplicaEffectKind.NoCacheEffect:
            case ReplicaEffectKind.Unchanged:
                break;
            default:
                throw new InvalidDataException("Unsupported effect in the retained pre-copy suffix.");
        }
    }

    private static void Add(HashSet<CacheKey> changed, HandoffInterval interval, string cache, System.ReadOnlySpan<byte> key)
    {
        if (HandoffInterval.Contains(interval, cache, key))
            _ = changed.Add(new CacheKey(cache, Encoding.UTF8.GetString(key)));
    }
}
