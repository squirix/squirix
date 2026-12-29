namespace Squirix.Server.ClusterRuntime.Dynamic;

internal enum RangePlacementKind
{
    /// <summary>Change the leader within the group.</summary>
    Leader = 1,

    /// <summary>Change the replica placement.</summary>
    Replica = 2,

    /// <summary>Move the interval to another group.</summary>
    Transfer = 3,

    /// <summary>Split the range and move one child.</summary>
    SplitAndMove = 4,

    /// <summary>Combine adjacent ranges.</summary>
    Merge = 5,

    /// <summary>Place the ranges on the same group.</summary>
    Colocate = 6,
}
