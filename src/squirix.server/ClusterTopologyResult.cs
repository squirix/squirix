using System.Diagnostics.CodeAnalysis;

namespace Squirix.Server;

/// <summary>Outcome of a topology read from a single server.</summary>
public sealed class ClusterTopologyResult
{
    internal ClusterTopologyResult(ClusterReadStatus status, ulong? revision)
    {
        Status = status;
        CatalogRevision = revision;
    }

    internal ClusterTopologyResult(ClusterTopology topology)
    {
        Status = ClusterReadStatus.Success;
        CatalogRevision = topology.CatalogRevision;
        Topology = topology;
    }

    /// <summary>Gets the applied catalog revision on success or when paging is required.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets a value indicating whether the read succeeded and <see cref="Topology"/> is available.</summary>
    [MemberNotNullWhen(true, nameof(Topology))]
    public bool IsSuccess => Topology != null;

    /// <summary>Gets the outcome of the topology read.</summary>
    public ClusterReadStatus Status { get; }

    /// <summary>Gets the topology on success, or null when the read was refused.</summary>
    public ClusterTopology? Topology { get; }
}
