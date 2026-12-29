using System;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Looks up a previously returned operation reference without initiating work.</summary>
public sealed class OperationQuery
{
    /// <summary>Gets the opaque reference supplied by the cluster.</summary>
    public required string OperationRef { get; init; }

    /// <summary>Gets the expected persistent cluster identity, if any.</summary>
    public Guid? ExpectedClusterId { get; init; }

    /// <summary>Gets the exact catalog revision to inspect, if pinned.</summary>
    public ulong? ExpectedCatalogRevision { get; init; }

    /// <summary>Gets a value indicating whether to require a fresh catalog quorum barrier.</summary>
    public bool Confirmed { get; init; } = true;
}
