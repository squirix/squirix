using System.Collections.Immutable;
using Squirix.Server.Attributes;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Membership and placement entries included in every published metadata checkpoint.</summary>
/// <param name="Admissions">Committed peer admissions.</param>
/// <param name="Groups">Committed group placements.</param>
[Immutable]
internal sealed record CatalogCheckpointPayload(ImmutableArray<CatalogAdmission> Admissions, ImmutableArray<CatalogGroupPlacement> Groups);
