using System;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

internal sealed partial class ReplicaNetworkFaults
{
    internal sealed class ReusedPosition
    {
        private readonly ulong _index;
        private readonly ulong _term;

        internal ReusedPosition(ulong index, ulong term)
        {
            _index = index;
            _term = term;
        }

        internal TaskCompletionSource Delivered { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal TaskCompletionSource<FollowerLogAppendResult> Reply { get; } = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal void Observe(in FollowerBatch batch, in FollowerLogAppendResult result)
        {
            if (batch.LeaderTerm <= _term || result.CurrentTerm != batch.LeaderTerm || result.LastLogIndex != _index)
                return;

            foreach (var entry in batch.Entries)
            {
                if (entry.LogIndex == _index && entry.Term == batch.LeaderTerm && string.Equals(
                        ReplicaLogCodec.DecodeBorrowed(entry.Payload)?.MutationKind,
                        ReplicaMutationKinds.LeaderNoop,
                        StringComparison.Ordinal))
                    _ = Reply.TrySetResult(result);
            }
        }
    }
}
