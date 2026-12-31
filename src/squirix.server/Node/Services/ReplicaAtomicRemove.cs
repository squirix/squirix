using System;
using System.Buffers;
using System.Buffers.Binary;
using System.Collections.Generic;
using System.IO;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>A single log effect for a canonical set of keys removed under a single authority.</summary>
internal static class ReplicaAtomicRemove
{
    internal const string Kind = "atomic-remove";

    internal static async ValueTask<int> CountLiveAsync(
        IRequestCache<StoredValue> local,
        string cacheName,
        string[] keys,
        DateTime now,
        ReplicaExpiryQuorum? expiryQuorum,
        CancellationToken token)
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

    internal static int DecodeRemoved(ReadOnlyMemory<byte> outcome)
    {
        if (outcome.Length != sizeof(int))
            throw InvalidRecord();

        var count = BinaryPrimitives.ReadInt32LittleEndian(outcome.Span);
        return count is >= 0 and <= AtomicSlotContract.MaximumKeys ? count : throw InvalidRecord();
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

    internal static byte[] EncodeRemoved(int count)
    {
        var encoded = GC.AllocateUninitializedArray<byte>(sizeof(int));
        BinaryPrimitives.WriteInt32LittleEndian(encoded, count);
        return encoded;
    }

    internal static bool MatchesNative(CatalogCheckpoint? state, string cache, string[] keys, string? anchor, in ClusterDirectHint hint)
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
            {
                if (parent.Id == stamp.RangeId)
                    return false;
            }
        }

        foreach (var overlay in ranges.Metadata.Overlays)
        {
            if (overlay.Parent == stamp.RangeId)
                return false;
        }

        return MatchesKeys(state, cache, keys, anchor, in hint);
    }

    internal static string[] ReadKeys(in ReplicaLogRecord record)
    {
        var reader = new WireReader(record.MutationPayload.Span);
        var size = reader.ItemCount(AtomicSlotContract.MaximumKeys);
        if (size == 0 || record.KeyPayload.IsEmpty || record.ExpiresUtcTicks != 0 || record.EvictedKey != null ||
            !string.Equals(record.RecordKind, GroupRecordKinds.UserMutation, StringComparison.Ordinal) || !ServerCacheName.TryParsePublic(record.CacheName, out _) ||
            !string.Equals(record.CacheName, record.OperationScope, StringComparison.Ordinal))
            throw InvalidRecord();

        var keys = new string[size];
        var previous = string.Empty;
        for (var i = 0; i < keys.Length; i++)
        {
            var key = reader.Text();
            if (!CacheKeyValidator.TryValidate(key, out _) || string.CompareOrdinal(previous, key) >= 0)
                throw InvalidRecord();
            keys[i] = key;
            previous = key;
        }

        var sameFirstKey = Encoding.UTF8.GetBytes(keys[0]).AsSpan().SequenceEqual(record.KeyPayload.Span);
        return sameFirstKey && reader.Remaining == 0 && DecodeRemoved(record.OutcomePayload) <= size ? keys : throw InvalidRecord();
    }

    internal static string[] ValidateKeys(IReadOnlyList<string> keys)
    {
        if (keys.Count is 0 or > AtomicSlotContract.MaximumKeys)
            throw new ServerCallException(FrameStatus.InvalidArgument, "Invalid atomic remove key count.");

        var canonical = new string[keys.Count];
        for (var i = 0; i < canonical.Length; i++)
        {
            var key = keys[i];
            if (!CacheKeyValidator.TryValidate(key, out _))
                throw new ServerCallException(FrameStatus.InvalidArgument, "Invalid atomic remove key.");
            canonical[i] = key;
        }

        // Keep the original wire order intact for the routing anchor.
        Array.Sort(canonical, StringComparer.Ordinal);
        var unique = 1;
        for (var i = 1; i < canonical.Length; i++)
        {
            if (!string.Equals(canonical[i], canonical[unique - 1], StringComparison.Ordinal))
                canonical[unique++] = canonical[i];
        }

        return unique == canonical.Length ? canonical : canonical[..unique];
    }

    private static InvalidDataException InvalidRecord() => new("Invalid atomic remove replica record.");

    private static bool MatchesKeys(CatalogCheckpoint state, string cache, string[] keys, string anchor, in ClusterDirectHint hint)
    {
        var anchorSeen = false;
        foreach (var key in keys)
        {
            var first = string.Equals(key, anchor, StringComparison.Ordinal);
            if (!NativeRangeAuthority.Matches(state, cache, key, in hint, first))
                return false;

            anchorSeen |= first;
        }

        return anchorSeen;
    }

    internal sealed record Request(
        string OperationId,
        string CacheName,
        string[] Keys,
        ReadOnlyMemory<byte> Encoded,
        byte[] Fingerprint,
        INodeLocator Owners,
        string? DirectAnchor = null);
}
