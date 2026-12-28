using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

/// <summary>Outcome of a topology read that requires catalog quorum.</summary>
public sealed class ConfirmedTopologyResult
{
    internal ConfirmedTopologyResult(ClusterReadView view)
    {
        Status = view.Status;
        CatalogRevision = view.Checkpoint?.Revision;
        if (Status != ReadStatus.Success)
            return;

        Topology = ConfirmedTopology.Create(view);
        if (Topology == null)
            Status = ReadStatus.CatalogNotReady;
    }

    /// <summary>Gets the catalog revision when available, including for oversized projections.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets a value indicating whether the confirmed topology is available.</summary>
    [MemberNotNullWhen(true, nameof(Topology))]
    public bool IsSuccess => Topology != null;

    /// <summary>Gets the outcome of the quorum read.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets the confirmed topology on success or null on refusal.</summary>
    public ConfirmedTopology? Topology { get; }
}
