using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>The catalog result returned over an authenticated admission session.</summary>
/// <param name="Status">The outcome of attempting admission.</param>
/// <param name="Admission">The applied receipt, when admission succeeded.</param>
/// <param name="Manifest">The identity of the accepting cluster.</param>
/// <param name="Checkpoint">The committed catalog state when newer than the caller's revision.</param>
[Immutable]
internal sealed record CatalogJoinReply(CatalogJoinStatus Status, CatalogAdmission? Admission, GenesisManifest? Manifest, byte[]? Checkpoint = null);
