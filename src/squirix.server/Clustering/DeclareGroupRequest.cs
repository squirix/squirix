using System;
using System.Collections.Immutable;

namespace Squirix.Server.Clustering;

/// <summary>Declares a data group with an unordered set of distinct voters.</summary>
public sealed class DeclareGroupRequest
{
    /// <summary>Gets the expected cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the stable operation identifier reused on retries.</summary>
    public required Guid OperationId { get; init; }

    /// <summary>Gets the preferred leader among the requested voters.</summary>
    public required string PreferredLeaderId { get; init; }

    /// <summary>Gets the initial voters and their expected incarnations.</summary>
    public required ImmutableArray<NodeReference> Voters { get; init; }
}
