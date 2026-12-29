using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Declares a data group with an unordered set of distinct voters.</summary>
public sealed class DeclareGroupRequest
{
    /// <summary>Gets the expected cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the stable operation identifier reused on retries.</summary>
    [JsonRequired]
    public Guid OperationId { get; init; } = Guid.NewGuid();

    /// <summary>Gets the preferred leader among the requested voters.</summary>
    public required string PreferredLeaderId { get; init; }

    /// <summary>Gets the initial voters and their expected incarnations.</summary>
    public required ImmutableArray<NodeReference> Voters { get; init; }
}
