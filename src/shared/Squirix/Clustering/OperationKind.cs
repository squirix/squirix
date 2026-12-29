#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>The domain that owns the durable operation identity.</summary>
public enum OperationKind
{
    /// <summary>No operation domain was specified.</summary>
    None = 0,

    /// <summary>Original data group declaration.</summary>
    GroupDeclaration = 1,

    /// <summary>Data replica assignment through promotion.</summary>
    ReplicaMove = 2,

    /// <summary>Metadata voter replacement.</summary>
    MetadataReplacement = 3,

    /// <summary>Expansion into an empty group.</summary>
    Expansion = 4,

    /// <summary>Evacuation and permanent volume retirement.</summary>
    NodeRemoval = 5,

    /// <summary>A placement action accepted by the catalog, including an action proposed by a manual evaluation.</summary>
    Placement = 6,

    /// <summary>One range change attempt within a plan.</summary>
    RangeChange = 7,

    /// <summary>A manual request to transfer data group leadership.</summary>
    LeadershipTransfer = 8,

    /// <summary>A bounded evaluation of the placement policy.</summary>
    PlacementEvaluation = 9,
}
