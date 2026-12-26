using System;
using System.Collections.Generic;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;

namespace Squirix.Server.UnitTests.Persistence.Replication;

internal static class ReplicaLogSetup
{
    internal static FollowerLogAppendRequest Append(ulong index, string payload) => FollowerFoundationScenario.Append("leader", index, 1UL, payload);

    internal static string IndexesOf(IReadOnlyList<FollowerLogEntry> entries)
    {
        var indexes = new List<string>(entries.Count);
        for (var i = 0; i < entries.Count; i++)
            indexes.Add(entries[i].LogIndex.ToString(CultureInfo.InvariantCulture));

        return string.Join(',', indexes);
    }

    internal static Task PublishSnapshotAsync(TempDirectory dir, string groupId, ulong included, CancellationToken cancellationToken) =>
        new GroupSnapshotStore(dir, groupId).PublishAsync(
            new GroupSnapshot(groupId, ReadOnlyMemory<byte>.Empty, 0UL, 1UL, included, included, Array.Empty<GroupIdempotencyRecord>(), DateTime.UnixEpoch),
            cancellationToken);

    internal static Task<GroupLogMetadata> ReadMetaAsync(TempDirectory dir, string groupId, CancellationToken cancellationToken) =>
        GroupMetadataFile.ReadAsync(GroupStoragePaths.GetMetadataPath(dir, groupId), cancellationToken);
}
