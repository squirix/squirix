using System;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
using Microsoft.Win32.SafeHandles;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.TestKit.Hosting;

/// <summary>Reads stopped range voters without opening a writable journal or replaying a mutation.</summary>
internal static class RegisterEffectAudit
{
    internal static List<Effect> Read(IEnumerable<string> volumes, string cache, CancellationToken token)
    {
        var entries = new Dictionary<(string Group, ulong Index), string>();
        var effects = new List<Effect>();
        foreach (var volume in volumes)
        {
            var root = Path.Join(volume, RangeVolume.DataName);
            var directory = Path.Join(root, GroupStoragePaths.RootSegment);
            foreach (var path in Directory.EnumerateFiles(directory, "group.meta", SearchOption.AllDirectories))
            {
                var read = GroupMetadataStore.Read(path);
                if (read.Status != GroupMetadataReadStatus.Valid)
                    throw new InvalidDataException($"Unreadable group metadata: {path}.");

                var meta = read.Metadata;
                if (string.Equals(meta.GroupId, CatalogLogCommand.GroupId, StringComparison.Ordinal) || meta.CommitIndex == 0)
                    continue;

                ReadPrefix(root, in meta, cache, entries, effects, token);
            }
        }

        foreach (var position in entries.Keys)
        {
            if (position.Index > 1 && !entries.ContainsKey((position.Group, position.Index - 1)))
                throw new InvalidDataException($"Missing committed prefix at {position}.");
        }

        return effects;
    }

    private static void ReadPrefix(
        string root,
        in GroupLogMetadata meta,
        string cache,
        Dictionary<(string Group, ulong Index), string> entries,
        List<Effect> effects,
        CancellationToken token)
    {
        var group = meta.GroupId;
        var left = GroupStoragePaths.GetLogSlotPath(root, group, 0);
        var right = GroupStoragePaths.GetLogSlotPath(root, group, 1);
        var (leftHead, leftLength) = Header(left);
        var (rightHead, rightLength) = Header(right);
        var (slot, _) = GroupLogSlots.Select(leftHead, leftLength, rightHead, rightLength, root);
        using var handle = File.OpenHandle(slot == 0 ? left : right);
        long offset = GroupLogSlots.HeaderSize;
        Span<byte> header = stackalloc byte[GroupLogCodec.FramePreambleByteCount + sizeof(int)];
        ulong previous = 0;
        while (previous < meta.CommitIndex)
        {
            token.ThrowIfCancellationRequested();
            ReadExactly(handle, header, offset);
            offset += header.Length;
            if (!GroupLogCodec.TryReadFrameHeaderLength(header, out var length) ||
                length - header.Length > RandomAccess.GetLength(handle) - offset)
                throw new InvalidDataException($"Invalid committed frame after {group}/{previous}.");

            var data = new byte[length];
            header.CopyTo(data);
            ReadExactly(handle, data.AsSpan(header.Length), offset);
            offset += length - header.Length;
            if (!GroupLogCodec.TryReadFrame(data, out var entry) || entry.LogIndex == 0 ||
                entry.LogIndex > meta.CommitIndex || (previous != 0 && entry.LogIndex != previous + 1))
                throw new InvalidDataException($"Invalid committed sequence after {group}/{previous}.");

            previous = entry.LogIndex;
            var position = (group, previous);
            var digest = Convert.ToHexString(SHA256.HashData(data));
            if (entries.TryAdd(position, digest))
                AddEffect(in entry, position, cache, effects);
            else if (!string.Equals(entries[position], digest, StringComparison.Ordinal))
                throw new InvalidDataException($"Divergent committed entries at {position}.");
        }
    }

    private static void AddEffect(
        in FollowerLogEntry entry,
        (string Group, ulong Index) position,
        string cache,
        List<Effect> effects)
    {
        if (RangeMutationCodec.ReadData(in entry) is not { } record || !string.Equals(record.CacheName, cache, StringComparison.Ordinal))
            return;

        if (!string.Equals(record.MutationKind, ReplicaMutationKinds.Set, StringComparison.Ordinal) ||
            ReplicaCacheApplier.Resolve(in record, out var value, out _) != ReplicaEffectKind.Upsert ||
            value == null || value.Value.Kind != StoredValueKind.Integer || !ReplicaOutcomeCodec.DecodeApplied(record.OutcomePayload))
            throw new InvalidDataException($"Unexpected register effect at {position}.");

        effects.Add(new Effect(
            position.Group,
            entry.LogIndex,
            entry.Term,
            record.OperationId,
            Encoding.UTF8.GetString(record.KeyPayload.Span),
            value.Value.Integer,
            Convert.ToHexString(record.OutcomePayload.Span)));
    }

    private static (byte[] Head, long Length) Header(string path)
    {
        if (!File.Exists(path))
            return ([], -1);

        using var handle = File.OpenHandle(path);
        var header = new byte[Math.Min(RandomAccess.GetLength(handle), GroupLogSlots.HeaderSize)];
        ReadExactly(handle, header, 0);
        return (header, RandomAccess.GetLength(handle));
    }

    private static void ReadExactly(SafeFileHandle handle, Span<byte> bytes, long offset)
    {
        while (!bytes.IsEmpty)
        {
            var read = RandomAccess.Read(handle, bytes, offset);
            if (read == 0)
                throw new EndOfStreamException();

            offset += read;
            bytes = bytes[read..];
        }
    }

    internal readonly record struct Effect(
        string Group, ulong Index, ulong Term, string Operation, string Key, long Value, string Receipt);
}
