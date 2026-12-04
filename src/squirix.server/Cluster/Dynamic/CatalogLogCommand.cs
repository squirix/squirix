using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>A versioned metadata log operation bound to its cluster and log position.</summary>
/// <param name="Version">The metadata command schema version.</param>
/// <param name="ClusterId">The cluster whose metadata group owns the command.</param>
/// <param name="Index">The exact log index.</param>
/// <param name="Term">The log term.</param>
/// <param name="Operation">The kind of committed catalog operation.</param>
/// <param name="GenesisDigest">The common digest supplied by an explicit genesis.</param>
/// <param name="Join">The authenticated join request, for an admission.</param>
/// <param name="AuthenticatedNode">The peer identity established during the request.</param>
[Immutable]
internal sealed record CatalogLogCommand(
    int Version,
    Guid ClusterId,
    ulong Index,
    ulong Term,
    CatalogOperation Operation,
    string? GenesisDigest,
    CatalogJoinRequest? Join,
    string? AuthenticatedNode)
{
    internal const int CurrentVersion = 1;
    internal const string GroupId = "cluster-catalog";
}
