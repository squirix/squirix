using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Requests evacuation and permanent retirement of one admitted volume.</summary>
public sealed class RemoveNodeRequest
{
    /// <summary>Gets the expected cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the original removal identifier. Reuse it for an exact retry.</summary>
    [JsonRequired]
    public Guid OperationId { get; init; } = Guid.NewGuid();

    /// <summary>Gets the member to evacuate.</summary>
    public required string NodeId { get; init; }

    /// <summary>Gets the expected volume incarnation of that member.</summary>
    public required Guid Incarnation { get; init; }
}
