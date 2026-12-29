using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a topology read that requires catalog quorum.</summary>
public sealed partial class ConfirmedTopologyResult
{
    /// <summary>Gets the catalog revision when available, including for oversized projections.</summary>
    [JsonInclude]
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets a value indicating whether the confirmed topology is available.</summary>
    [MemberNotNullWhen(true, nameof(Topology))]
    public bool IsSuccess => Topology != null;

    /// <summary>Gets the outcome of the quorum read.</summary>
    [JsonInclude]
    public ReadStatus Status { get; internal init; }

    /// <summary>Gets the confirmed topology on success or null on refusal.</summary>
    [JsonInclude]
    public ConfirmedTopology? Topology { get; internal init; }
}
