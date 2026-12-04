using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Evidence of a frozen source and the exact complete image durably staged at the target.</summary>
/// <param name="Freeze">The source's committed freeze position.</param>
/// <param name="Ready">The target's committed manifest position.</param>
/// <param name="ManifestDigest">The lowercase hex SHA-256 digest of the entire staged interval.</param>
[Immutable]
internal sealed record CatalogTransferDecision(CatalogTransferPosition Freeze, CatalogTransferPosition Ready, string ManifestDigest)
{
    internal bool IsValid() => Freeze.IsValid() && Ready.IsValid() &&
        ManifestDigest is { Length: 64 } && CatalogTransferBoundary.IsHex(ManifestDigest);
}
