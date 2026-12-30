#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

internal enum ClusterMethod : uint
{
    /// <summary>Identifies the RemoveNode call.</summary>
    RemoveNode = 1,

    /// <summary>Identifies the GetOperation call.</summary>
    GetOperation = 2,

    /// <summary>Identifies the GetOperations call.</summary>
    GetOperations = 3,

    /// <summary>Identifies the GetNodes call.</summary>
    GetNodes = 4,

    /// <summary>Identifies the GetGroups call.</summary>
    GetGroups = 5,

    /// <summary>Identifies the GetRanges call.</summary>
    GetRanges = 6,

    /// <summary>Identifies the GetConfirmedSnapshot call.</summary>
    GetConfirmedSnapshot = 7,

    /// <summary>Identifies the GetSnapshot call.</summary>
    GetSnapshot = 8,

    /// <summary>Identifies the GetConfirmedTopology call.</summary>
    GetConfirmedTopology = 9,

    /// <summary>Identifies the GetTopology call.</summary>
    GetTopology = 10,

    /// <summary>Identifies the SetPlacementPolicy call.</summary>
    SetPlacementPolicy = 11,

    /// <summary>Identifies the PauseRebalancing call.</summary>
    PauseRebalancing = 12,

    /// <summary>Identifies the ResumeRebalancing call.</summary>
    ResumeRebalancing = 13,

    /// <summary>Identifies the EnrollNode call.</summary>
    EnrollNode = 14,

    /// <summary>Identifies the Rebalance call.</summary>
    Rebalance = 15,

    /// <summary>Identifies the CreateGroup call.</summary>
    CreateGroup = 16,

    /// <summary>Identifies the MoveReplica call.</summary>
    MoveReplica = 17,

    /// <summary>Identifies the Expand call.</summary>
    Expand = 18,

    /// <summary>Identifies the TransferLeadership call.</summary>
    TransferLeadership = 19,

    /// <summary>Identifies the Watch call.</summary>
    Watch = 20,

    /// <summary>Identifies the Capabilities call.</summary>
    Capabilities = 21,

    /// <summary>Identifies the GetPlacement call.</summary>
    GetPlacement = 22,

    /// <summary>Identifies the GetNodeLimits call.</summary>
    GetNodeLimits = 23,

    /// <summary>Reads an admitted member.</summary>
    GetNode = 24,

    /// <summary>Reads a replica group.</summary>
    GetGroup = 25,

    /// <summary>Updates an enrolled placement budget.</summary>
    SetNodeLimits = 26,
}
