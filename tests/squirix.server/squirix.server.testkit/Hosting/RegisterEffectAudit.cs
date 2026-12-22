using System;
using System.Collections.Generic;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using System.Threading;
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
    internal readonly record struct Effect(
        string Group, ulong Index, ulong Term, string Operation, string Key, long Value, string Receipt);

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
                if (meta.GroupId == CatalogLogCommand.GroupId || meta.CommitIndex == 0)
                    continue;

                ReadPrefix(root, meta);
            }
        }

        foreach (var position in entries.Keys)
        {
            if (position.Index > 1 && !entries.ContainsKey((position.Group, position.Index - 1)))
                throw new InvalidDataException($"Missing committed prefix at {position}.");
        }

        return effects;

        void ReadPrefix(string root, GroupLogMetadata meta)
        {
            var group = meta.GroupId;
            var left = GroupStoragePaths.GetLogSlotPath(root, group, 0);
            var right = GroupStoragePaths.GetLogSlotPath(root, group, 1);
            var a = Header(left);
            var b = Header(right);
            var (slot, _) = GroupLogSlots.Select(a.Head, a.Length, b.Head, b.Length, root);
            using var stream = File.OpenRead(slot == 0 ? left : right);
            stream.Position = GroupLogSlots.HeaderSize;
            var header = new byte[GroupLogCodec.FramePreambleByteCount + sizeof(int)];
            ulong previous = 0;
            while (previous < meta.CommitIndex)
            {
                token.ThrowIfCancellationRequested();
                stream.ReadExactly(header);
                if (!GroupLogCodec.TryReadFrameHeaderLength(header, out var length) ||
                    length - header.Length > stream.Length - stream.Position)
                    throw new InvalidDataException($"Invalid committed frame after {group}/{previous}.");

                var data = new byte[length];
                header.CopyTo(data, 0);
                stream.ReadExactly(data.AsSpan(header.Length));
                if (!GroupLogCodec.TryReadFrame(data, out var entry) || entry.LogIndex == 0 ||
                    entry.LogIndex > meta.CommitIndex || (previous != 0 && entry.LogIndex != previous + 1))
                    throw new InvalidDataException($"Invalid committed sequence after {group}/{previous}.");

                previous = entry.LogIndex;
                var position = (group, previous);
                var digest = Convert.ToHexString(SHA256.HashData(data));
                if (!entries.TryAdd(position, digest))
                {
                    if (entries[position] != digest)
                        throw new InvalidDataException($"Divergent committed entries at {position}.");

                    continue;
                }

                if (RangeMutationCodec.ReadData(in entry) is not { } record || record.CacheName != cache)
                    continue;

                if (record.MutationKind != ReplicaMutationKinds.Set ||
                    ReplicaCacheApplier.Resolve(in record, out var value, out _) != ReplicaEffectKind.Upsert ||
                    value == null || value.Value.Kind != StoredValueKind.Integer || !ReplicaOutcomeCodec.DecodeApplied(record.OutcomePayload))
                    throw new InvalidDataException($"Unexpected register effect at {position}.");

                effects.Add(new Effect(group, entry.LogIndex, entry.Term, record.OperationId,
                    Encoding.UTF8.GetString(record.KeyPayload.Span), value.Value.Integer, Convert.ToHexString(record.OutcomePayload.Span)));
            }
        }
    }

    private static (byte[] Head, long Length) Header(string path)
    {
        if (!File.Exists(path))
            return ([], -1);

        using var stream = File.OpenRead(path);
        var header = new byte[Math.Min(stream.Length, GroupLogSlots.HeaderSize)];
        stream.ReadExactly(header);
        return (header, stream.Length);
    }
}
