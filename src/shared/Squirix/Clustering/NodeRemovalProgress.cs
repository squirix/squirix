using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Evacuation progress for an admitted volume that has not yet been retired.</summary>
public sealed partial class NodeRemovalProgress
{
    /// <summary>Gets the removal request identifier.</summary>
    [JsonInclude]
    public Guid OperationId { get; internal init; }

    /// <summary>Gets the member being evacuated.</summary>
    [JsonInclude]
    public string NodeId { get; internal init; }

    /// <summary>Gets the expected volume identity.</summary>
    [JsonInclude]
    public Guid Incarnation { get; internal init; }

    /// <summary>Gets the revision that accepted the removal.</summary>
    [JsonInclude]
    public ulong AcceptedRevision { get; internal init; }

    /// <summary>Gets the current stage and outstanding group count, including metadata.</summary>
    [JsonInclude]
    public NodeRemovalStatus Status { get; internal init; }
}
