using System;

namespace Squirix.Server.Clustering;

/// <summary>Controls the consistency and expected identity of a snapshot read.</summary>
public sealed class SnapshotQuery
{
    /// <summary>Gets the expected persistent cluster identifier, if pinned.</summary>
    public Guid? ExpectedClusterId { get; init; }

    /// <summary>Gets a value indicating whether a catalog leader read barrier is required. Local reads contact no peers.</summary>
    /// <remarks>Use <see cref="Cluster.GetConfirmedSnapshotAsync"/> for a statically non-null revision and placement on success.</remarks>
    public bool RequireCatalogQuorum { get; init; }
}
