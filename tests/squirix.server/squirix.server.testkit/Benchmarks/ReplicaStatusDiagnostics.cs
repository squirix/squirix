using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Composition;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit.Diagnostics;
using Squirix.Server.TestKit.Hosting;

namespace Squirix.Server.TestKit.Benchmarks;

/// <summary>Reports the live replica state before the caller releases the test nodes.</summary>
internal static class ReplicaStatusDiagnostics
{
    internal static async Task WriteAsync(TestCluster<ClusterStartOptions>? cluster)
    {
        if (cluster == null)
            return;

        using var deadline = new CancellationTokenSource(TimeSpan.FromSeconds(3), TimeProvider.System);
        foreach (var member in cluster.Topology)
        {
            if (cluster.TryGetNode(member.NodeId, out var node))
                await WriteNodeAsync(member.NodeId, node, deadline.Token).ConfigureAwait(false);
        }
    }

    private static async Task WriteNodeAsync(string nodeId, ITestNodeHost node, CancellationToken token)
    {
        try
        {
            if (node.Services.Find<IReplicaStatusSource>() is not { } source)
                return;

            var snapshot = await source.GetSnapshotsAsync(token).ConfigureAwait(false);
            foreach (var group in snapshot)
            {
                var buffer =
                    $"// Replica {nodeId}/{group.GroupId}: role={group.Role} term={group.CurrentTerm} observed={group.ObservedTerm} last={group.LastLogIndex} commit={group.CommitIndex} applied={group.LastAppliedIndex} member={group.MemberState} authority={group.HasAuthority} quorum={group.WriteQuorumAvailable}"
                       .AsMemory();
                await TestLog.Output.WriteLineAsync(buffer, token).ConfigureAwait(false);
                foreach (var copy in group.Peers)
                {
                    var memory = $"// Replica peer {nodeId}/{group.GroupId}/{copy.PeerId}: state={copy.State} lag={copy.LagEntries}".AsMemory();
                    await TestLog.Output.WriteLineAsync(memory, token).ConfigureAwait(false);
                }
            }
        }
        catch (Exception exception) when (exception is InvalidOperationException or IOException or OperationCanceledException)
        {
            await TestLog.Output.WriteLineAsync($"// Replica {nodeId}: diagnostic unavailable ({exception.GetType().Name}).".AsMemory(), CancellationToken.None)
                         .ConfigureAwait(false);
        }
    }
}
