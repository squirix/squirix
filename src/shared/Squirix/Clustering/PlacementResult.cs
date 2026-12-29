using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a confirmed placement read.</summary>
public sealed class PlacementResult
{
    [JsonConstructor]
    internal PlacementResult(ReadStatus status, PlacementPolicy? policy = null)
    {
        Status = status;
        Policy = policy;
    }

    /// <summary>Gets the catalog read outcome.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets a value indicating whether the requested policy is available.</summary>
    [MemberNotNullWhen(true, nameof(Policy))]
    public bool IsSuccess => Policy != null;

    /// <summary>Gets the requested policy on success.</summary>
    public PlacementPolicy? Policy { get; }
}
