namespace Squirix.Server.ClusterRuntime.Dynamic;

internal enum RangeCatalogAction
{
    /// <summary>Create the initial range map.</summary>
    Initial = 1,

    /// <summary>Reserve the proposed transition.</summary>
    Reserve = 2,

    /// <summary>Commit the catalog decision.</summary>
    Commit = 3,

    /// <summary>Cancel the pending transition.</summary>
    Abort = 4,

    /// <summary>Publish the ownership change.</summary>
    Publish = 5,

    /// <summary>Release the completed reservation.</summary>
    Release = 6,

    /// <summary>Begin draining the selected host.</summary>
    Drain = 7,

    /// <summary>Retire the old owner after publication.</summary>
    Retire = 8,

    /// <summary>Apply the placement policy.</summary>
    Policy = 9,

    /// <summary>Enroll a host for placement.</summary>
    EnrollHost = 10,

    /// <summary>Record a change in capacity grants.</summary>
    Grant = 11,

    /// <summary>Start an expansion plan.</summary>
    Expand = 12,

    /// <summary>Change a replica assignment.</summary>
    AssignReplica = 13,

    /// <summary>Replace limits without changing enrollment or physical identity.</summary>
    UpdateBudget = 14,
}
