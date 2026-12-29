using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Published routing, placement and progress at a single catalog revision.</summary>
public sealed partial class Snapshot
{
    /// <summary>Gets the opaque local event cursor captured before reading this snapshot. A restart requires a fresh snapshot.</summary>
    [JsonInclude]
    public string EventCursor { get; internal set; }

    /// <summary>Gets the membership, replica observations and published base routes.</summary>
    [JsonInclude]
    public Topology Topology { get; internal init; }

    /// <summary>Gets the placement policy and budget once initialized.</summary>
    [JsonInclude]
    public PlacementSnapshot? Placement { get; internal init; }

    /// <summary>Gets the retained expansion, if any.</summary>
    [JsonInclude]
    public Expansion? Expansion { get; internal init; }

    /// <summary>Gets the ongoing node removal, if any.</summary>
    [JsonInclude]
    public NodeRemovalProgress? Removal { get; internal init; }

    /// <summary>Gets the unreleased changes in catalog order.</summary>
    [JsonInclude]
    public ImmutableArray<RangeTransition> ActiveRangeChanges { get; internal init; }

    /// <summary>Gets the published prefixes still in effect, including released batches.</summary>
    [JsonInclude]
    public ImmutableArray<PartialTransfer> PartialTransfers { get; internal init; }
}
