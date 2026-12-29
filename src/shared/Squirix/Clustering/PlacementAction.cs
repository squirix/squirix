#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Action selected by the placement planner.</summary>
public enum PlacementAction
{
    /// <summary>Transfer leadership.</summary>
    LeaderTransfer = 0,

    /// <summary>Move a replica.</summary>
    ReplicaMove = 1,

    /// <summary>Move a range.</summary>
    RangeTransfer = 2,

    /// <summary>Split a range and move one child.</summary>
    SplitAndMove = 3,

    /// <summary>Merge adjacent ranges.</summary>
    Merge = 4,

    /// <summary>Move adjacent ranges to the same group.</summary>
    Colocate = 5,
}
