using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Independent of the append gateway so a contact can never enter a read-index round.</summary>
internal interface IReplicaHeartbeatGateway
{
    /// <summary>Requests contact without updating a log position.</summary>
    /// <param name="nodeId">Follower identity.</param>
    /// <param name="header">Group, leader term and membership of the active pipeline.</param>
    /// <param name="token">Probe cancellation.</param>
    /// <returns>The renewed term, a higher observed term, or zero on refusal.</returns>
    Task<ulong> HeartbeatAsync(string nodeId, ReplicaRpcHeader header, CancellationToken token);
}
