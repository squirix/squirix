using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>A single log effect for a canonical set of keys removed under a single authority.</summary>
internal static class ReplicaAtomicRemove
{
    internal const string Kind = "atomic-remove";

    internal static bool MatchesNative(CatalogCheckpoint? state, string cache, string[] keys, string? anchor, ClusterDirectHint hint)
    {
        if (state?.Ranges is not { } ranges || hint.Range is not { } stamp || stamp.Attempt != Guid.Empty || hint.Asking || anchor == null)
            return false;

        // A reservation can fence the parent before the first publication. A published prefix then
        // survives release of its individual batch until the final ownership change.
        foreach (var decision in ranges.Metadata.Decisions)
        {
            if (decision.Released != 0)
                continue;

            foreach (var parent in decision.Change.Parents)
                if (parent.Id == stamp.RangeId)
                    return false;
        }

        foreach (var overlay in ranges.Metadata.Overlays)
            if (overlay.Parent == stamp.RangeId)
                return false;

        var anchorSeen = false;
        foreach (var key in keys)
        {
            var first = key == anchor;
            if (!NativeRangeAuthority.Matches(state, cache, key, hint, requireHash: first))
                return false;

            anchorSeen |= first;
        }

        return anchorSeen;
    }

    internal static string[] ValidateKeys(IReadOnlyList<string> keys, bool range = false)
    {
        if (keys.Count is 0 or > AtomicSlotContract.MaximumKeys)
            throw new ServerCallException(FrameStatus.InvalidArgument, "Invalid atomic remove key count.");

        var unique = new SortedSet<string>(StringComparer.Ordinal);
        var slot = -1;
        foreach (var key in keys)
        {
            if (!CacheKeyValidator.TryValidate(key, out _))
                throw new ServerCallException(FrameStatus.InvalidArgument, "Invalid atomic remove key.");
            var next = range ? 0 : RedisHashSlot.GetSlot(key);
            if (slot != -1 && slot != next)
                throw new ServerCallException(FrameStatus.FailedPrecondition, AtomicSlotContract.CrossSlotDetail);

            slot = next;
            _ = unique.Add(key);
        }

        var canonical = new string[unique.Count];
        unique.CopyTo(canonical);
        return canonical;
    }

    internal static byte[] EncodeKeys(string[] canonical)
    {
        var output = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(output);
        writer.ItemCount(canonical.Length, AtomicSlotContract.MaximumKeys);
        foreach (var key in canonical)
            writer.Text(key);
        return WireReader.CopyBytes(output.WrittenSpan);
    }

    internal static string[] ReadKeys(in ReplicaLogRecord record)
    {
        var reader = new WireReader(record.MutationPayload.Span);
        var size = reader.ItemCount(AtomicSlotContract.MaximumKeys);
        if (size == 0 || record.KeyPayload.IsEmpty || record.ExpiresUtcTicks != 0 || record.EvictedKey != null ||
            !string.Equals(record.RecordKind, GroupRecordKinds.UserMutation, StringComparison.Ordinal) ||
            !ServerCacheName.TryParsePublic(record.CacheName, out _) ||
            !string.Equals(record.CacheName, record.OperationScope, StringComparison.Ordinal))
            throw InvalidRecord();

        var slot = record.RangeFramed ? 0 : RedisHashSlot.GetSlot(record.KeyPayload.Span);
        var keys = new string[size];
        var previous = string.Empty;
        for (var i = 0; i < keys.Length; i++)
        {
            var key = reader.Text();
            if (!CacheKeyValidator.TryValidate(key, out _) || string.CompareOrdinal(previous, key) >= 0 || (!record.RangeFramed && RedisHashSlot.GetSlot(key) != slot))
                throw InvalidRecord();
            keys[i] = key;
            previous = key;
        }

        var sameFirstKey = System.Text.Encoding.UTF8.GetBytes(keys[0]).AsSpan().SequenceEqual(record.KeyPayload.Span);
        return sameFirstKey && reader.Remaining == 0 && DecodeRemoved(record.OutcomePayload) <= size ? keys : throw InvalidRecord();
    }

    internal static int DecodeRemoved(ReadOnlyMemory<byte> outcome)
    {
        if (outcome.Length != sizeof(int))
            throw InvalidRecord();

        var count = BinaryPrimitives.ReadInt32LittleEndian(outcome.Span);
        return count is >= 0 and <= AtomicSlotContract.MaximumKeys ? count : throw InvalidRecord();
    }

    internal static byte[] EncodeRemoved(int count)
    {
        var encoded = GC.AllocateUninitializedArray<byte>(sizeof(int));
        BinaryPrimitives.WriteInt32LittleEndian(encoded, count);
        return encoded;
    }

    internal static void RequireOwner(INodeLocator owners, ReplicaSourceAuthority source, string groupId, string cacheName, string[] keys)
    {
        foreach (var key in keys)
        {
            if (!string.Equals(owners.GetOwner(cacheName, key), groupId, StringComparison.Ordinal))
                throw ServerOpContract.SlotTransferInProgress();

            source.RequireServing(cacheName, key);
        }
    }

    internal static async ValueTask<int> CountLiveAsync(
        IRequestCache<StoredValue> local, string cacheName, string[] keys, DateTime now, ReplicaExpiryQuorum? expiryQuorum, CancellationToken token)
    {
        var count = 0;
        foreach (var key in keys)
        {
            var entry = await local.GetEntryAsync(new CacheKey(cacheName, key), token).ConfigureAwait(false);
            if (entry == null)
                continue;

            if (entry.ExpiresUtc is { } deadline)
            {
                expiryQuorum?.RequireAgreement(deadline, now);
                if (deadline <= now)
                    continue;
            }

            count++;
        }

        return count;
    }

    private static InvalidDataException InvalidRecord() => new("Invalid atomic remove replica record.");

    internal sealed record Request(
        string OperationId,
        string CacheName,
        string[] Keys,
        ReadOnlyMemory<byte> Encoded,
        byte[] Fingerprint,
        INodeLocator Owners,
        string? DirectAnchor = null);
}
