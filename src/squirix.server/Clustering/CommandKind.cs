namespace Squirix.Server.Clustering;

/// <summary>Cluster administration operations available for explicit authorization.</summary>
public enum CommandKind
{
    /// <summary>No command has been selected.</summary>
    None = 0,

    /// <summary>POST /cluster/v1/groups.</summary>
    DeclareGroup = 1,

    /// <summary>PUT /cluster/v1/placement/host.</summary>
    EnrollPlacementHost = 2,

    /// <summary>PUT /cluster/v1/placement.</summary>
    ApplyPlacement = 3,

    /// <summary>POST /cluster/v1/placement/pause.</summary>
    PauseRebalancing = 4,

    /// <summary>POST /cluster/v1/placement/resume.</summary>
    ResumeRebalancing = 5,

    /// <summary>POST /cluster/v1/replica-assignments.</summary>
    MoveReplica = 6,

    /// <summary>POST /cluster/v1/expansions.</summary>
    Expand = 7,

    /// <summary>POST /cluster/v1/removals.</summary>
    RemoveNode = 8,

    /// <summary>POST /cluster/v1/leadership-transfers. Requests an election with a preferred data voter.</summary>
    TransferLeadership = 9,

    /// <summary>POST /cluster/v1/placement/evaluations. Requests one placement evaluation.</summary>
    Rebalance = 10,
}
