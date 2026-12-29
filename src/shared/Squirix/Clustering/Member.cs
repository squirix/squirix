using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>An active admission in the catalog. Membership alone does not establish reachability.</summary>
public sealed class Member
{
    [JsonConstructor]
    internal Member()
    {
    }

    /// <summary>Gets the persistent identity of the source cluster.</summary>
    [JsonInclude]
    public Guid ClusterId { get; internal init; }

    /// <summary>Gets the authenticated member identifier.</summary>
    [JsonInclude]
    public string NodeId { get; internal init; } = string.Empty;

    /// <summary>Gets the durable volume identity.</summary>
    [JsonInclude]
    public Guid Incarnation { get; internal init; }

    /// <summary>Gets the admission operation identifier, or null for a founder.</summary>
    [JsonInclude]
    public Guid? AdmissionId { get; internal init; }

    /// <summary>Gets a value indicating whether this node has an active removal plan.</summary>
    [JsonInclude]
    public bool IsDraining { get; internal init; }

    /// <summary>Gets the last validated placement sample time for this host. Null means availability is unknown.</summary>
    [JsonInclude]
    public DateTimeOffset? LastObservedAtUtc { get; internal set; }

    /// <summary>Captures this exact admitted volume for a subsequent command.</summary>
    /// <returns>A reference that rejects a replacement volume with the same name.</returns>
    public NodeReference ToReference() => new() { NodeId = NodeId, Incarnation = Incarnation };
}
