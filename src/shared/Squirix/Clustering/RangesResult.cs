using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>One page of published base intervals in key order.</summary>
public sealed partial class RangesResult : PageResult<KeyRange>
{
    /// <summary>Gets the published base map revision on success.</summary>
    [JsonInclude]
    public ulong? RangeMapRevision { get; internal init; }

    /// <summary>Gets whether published prefixes supplement the base map, or null on refusal.</summary>
    [JsonInclude]
    public bool? HasRangeOverlays { get; internal init; }
}
