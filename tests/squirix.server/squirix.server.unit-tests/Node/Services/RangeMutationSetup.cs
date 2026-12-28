using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using static Squirix.Server.UnitTests.Node.Services.RangeParticipantSetup;

namespace Squirix.Server.UnitTests.Node.Services;

internal static class RangeMutationSetup
{
    internal static ReplicaLogRecord Removal(ulong index)
    {
        var time = DateTimeOffset.FromUnixTimeMilliseconds(1_800_000_000_000);
        var operation = Guid.CreateVersion7(time).ToString("N");
        return new ReplicaLogRecord(
            index,
            2,
            operation,
            "cache",
            ReplicaOperationFingerprints.Remove(operation, "cache", "gone"),
            GroupRecordKinds.UserMutation,
            "cache",
            Encoding.UTF8.GetBytes("gone"),
            ReplicaMutationKinds.Remove,
            default,
            ReplicaOutcomeCodec.Applied,
            0,
            time.UtcTicks,
            0);
    }

    internal static async Task<bool> TryAppendAsync(ReplicaGroupRegistry registry, RangeMutationCodec authority, ReplicaLogRecord mutation, CancellationToken token)
    {
        var index = mutation.LogIndex;
        var entry = new FollowerLogEntry(index, 2, authority.Encode(in mutation));
        var follower = new ReplicaFollower(registry, new SourceMembers());
        var batch = new FollowerBatch([entry], "b", 2, index - 1, index == 2 ? 1UL : 2UL, index - 1);
        return (await follower.AppendAsync(Source.StorageId, registry.TopologyFingerprint, 1, batch, token)).Success;
    }

    private sealed class SourceMembers : IReplicaMembership
    {
        public bool IsMember(string groupId, string nodeId) => string.Equals(groupId, Source.StorageId, StringComparison.Ordinal) &&
                                                               (string.Equals(nodeId, "a", StringComparison.Ordinal) || string.Equals(nodeId, "b", StringComparison.Ordinal) ||
                                                                string.Equals(nodeId, "c", StringComparison.Ordinal));
    }
}
