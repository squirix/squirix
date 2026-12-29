using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Progress of a local node removal request observed on the current catalog leader.</summary>
public sealed partial class NodeRemovalStatus
{
    /// <summary>Gets the outstanding action or the preflight refusal.</summary>
    [JsonInclude]
    public string Reason { get; internal init; }

    /// <summary>Gets the number of unconfirmed replacements including the metadata group.</summary>
    [JsonInclude]
    public int RemainingGroups { get; internal init; }

    /// <summary>Gets the observed catalog revision, or the original retirement revision for a completed request.</summary>
    [JsonInclude]
    public ulong Revision { get; internal init; }

    /// <summary>Gets the stage. Only Removed confirms that the identity is permanently excluded.</summary>
    [JsonInclude]
    public string Stage { get; internal init; }
}
