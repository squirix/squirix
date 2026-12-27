namespace Squirix.ProtocolModel;

internal enum GeometryStep
{
    /// <summary>Create a group.</summary>
    Create = 1,

    /// <summary>Confirm readiness to serve.</summary>
    Ready = 2,

    /// <summary>Reserve the affected ranges.</summary>
    Reserve = 3,

    /// <summary>Fence the source.</summary>
    Fence = 4,

    /// <summary>Seal the destination copy.</summary>
    Seal = 5,

    /// <summary>Commit the catalog decision.</summary>
    Decide = 6,

    /// <summary>Activate successor ranges.</summary>
    Activate = 7,

    /// <summary>Publish the new mapping.</summary>
    Publish = 8,

    /// <summary>Release source state.</summary>
    Release = 9,

    /// <summary>Abort a pending attempt.</summary>
    Abort = 10,

    /// <summary>Stop the group.</summary>
    Crash = 11,

    /// <summary>Restore durable state.</summary>
    Recover = 12,

    /// <summary>Advance group membership.</summary>
    Reconfigure = 13,

    /// <summary>Retire an idle group.</summary>
    Retire = 14,

    /// <summary>Observe serving authority.</summary>
    Serve = 15,

    /// <summary>Restore source access after abort.</summary>
    Unfreeze = 16,

    /// <summary>Clear a completed attempt.</summary>
    Finish = 17,

    /// <summary>Pause reservations.</summary>
    Pause = 18,

    /// <summary>Resume reservations.</summary>
    Resume = 19,
}
