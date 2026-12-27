namespace Squirix.Server;

/// <summary>Outcome of a topology read from a single server.</summary>
public sealed class ClusterTopologyResult
{
    internal ClusterTopologyResult(ClusterReadStatus status)
    {
        Status = status;
    }

    internal ClusterTopologyResult(ClusterTopology topology)
    {
        Status = ClusterReadStatus.Success;
        Topology = topology;
    }

    /// <summary>Gets the outcome of the topology read.</summary>
    public ClusterReadStatus Status { get; }

    /// <summary>Gets the topology on success, or null when the read was refused.</summary>
    public ClusterTopology? Topology { get; }
}
