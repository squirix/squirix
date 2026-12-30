using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a confirmed node limit read.</summary>
public sealed class NodeLimitsResult
{
    [JsonConstructor]
    internal NodeLimitsResult(ReadStatus status, NodeLimits? limits = null)
    {
        Status = status;
        Limits = limits;
    }

    /// <summary>Gets the catalog read outcome.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets a value indicating whether the requested limits are available.</summary>
    [MemberNotNullWhen(true, nameof(Limits))]
    public bool IsSuccess => Limits != null;

    /// <summary>Gets the requested limits on success.</summary>
    [JsonPropertyName("Host")]
    public NodeLimits? Limits { get; }
}
