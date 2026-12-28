using System.Collections.Immutable;
using System.Text.Json.Serialization;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Membership and placement entries included in every published metadata checkpoint.</summary>
/// <param name="Admissions">Committed peer admissions.</param>
/// <param name="Groups">Committed group placements.</param>
/// <param name="MetadataVoting">The exact committed metadata voting record after a change from genesis.</param>
/// <param name="MetadataLearners">Committed metadata replacement operations and their durability proofs.</param>
/// <param name="Retirements">Final exclusions, in commit order.</param>
[Immutable]
internal sealed record CatalogCheckpointPayload(
    ImmutableArray<CatalogAdmission> Admissions,
    ImmutableArray<CatalogGroupPlacement> Groups,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingNull)]
    CatalogMetadataVoting? MetadataVoting = null,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    ImmutableArray<CatalogLearnerAssignment> MetadataLearners = default,
    [property: JsonIgnore(Condition = JsonIgnoreCondition.WhenWritingDefault)]
    ImmutableArray<CatalogRetirement> Retirements = default);
