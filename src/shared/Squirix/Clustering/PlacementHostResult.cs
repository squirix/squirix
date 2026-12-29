using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a confirmed placement host read.</summary>
public sealed class PlacementHostResult
{
    [JsonConstructor]
    internal PlacementHostResult(ReadStatus status, PlacementHost? host = null)
    {
        Status = status;
        Host = host;
    }

    /// <summary>Gets the catalog read outcome.</summary>
    public ReadStatus Status { get; }

    /// <summary>Gets a value indicating whether the requested host is available.</summary>
    [MemberNotNullWhen(true, nameof(Host))]
    public bool IsSuccess => Host != null;

    /// <summary>Gets the requested host on success.</summary>
    public PlacementHost? Host { get; }
}
