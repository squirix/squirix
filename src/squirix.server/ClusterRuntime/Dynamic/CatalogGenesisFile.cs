using System;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Durable binding of this local voter to a common genesis manifest.</summary>
/// <param name="LocalNodeId">The authenticated local node identifier.</param>
/// <param name="LocalIncarnation">The local disk incarnation.</param>
/// <param name="Manifest">The shared genesis manifest.</param>
/// <param name="Digest">The SHA-256 digest of the canonical manifest.</param>
[Immutable]
internal sealed record CatalogGenesisFile(string LocalNodeId, Guid LocalIncarnation, GenesisManifest Manifest, string Digest);
