using System;

namespace Squirix.Server;

/// <summary>Controls the consistency and expected identity of a topology read.</summary>
public sealed class ClusterTopologyQuery
{
    /// <summary>Gets the expected persistent cluster identifier, if pinned.</summary>
    public Guid? ExpectedClusterId { get; init; }

    /// <summary>Gets a value indicating whether a catalog leader read barrier is required. Local reads contact no peers.</summary>
    public bool RequireCatalogQuorum { get; init; }
}
