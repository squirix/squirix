using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>The durable local binding to a successful catalog admission.</summary>
/// <param name="Admission">The exact committed receipt.</param>
/// <param name="Manifest">The canonical initial metadata voter identities.</param>
/// <param name="Digest">The digest of the canonical manifest.</param>
[Immutable]
internal sealed record CatalogJoinReceipt(CatalogAdmission Admission, GenesisManifest Manifest, string Digest);
