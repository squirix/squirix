using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a topology read from a single server.</summary>
public sealed class TopologyResult
{
#if !SQUIRIX_SERVER
    [JsonConstructor]
    internal TopologyResult()
    {
    }
#endif

    internal TopologyResult(ReadStatus status, ulong? revision)
    {
        Status = status;
        CatalogRevision = revision;
    }

    internal TopologyResult(Topology topology)
    {
        Status = ReadStatus.Success;
        CatalogRevision = topology.CatalogRevision;
        Topology = topology;
    }

    /// <summary>Gets the applied catalog revision on success or when paging is required.</summary>
    [JsonInclude]
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets a value indicating whether the read succeeded and <see cref="Topology"/> is available.</summary>
    [MemberNotNullWhen(true, nameof(Topology))]
    public bool IsSuccess => Topology != null;

    /// <summary>Gets the outcome of the topology read.</summary>
    [JsonInclude]
    public ReadStatus Status { get; internal init; }

    /// <summary>Gets the topology on success, or null when the read was refused.</summary>
    [JsonInclude]
    public Topology? Topology { get; internal init; }
}
