#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Reason for a cluster command outcome.</summary>
public enum CommandCode
{
    /// <summary>The effect could not be established.</summary>
    Unknown = 0,

    /// <summary>The submitted entry changed the resource.</summary>
    Applied = 1,

    /// <summary>The requested policy already matched at the expected revisions.</summary>
    Unchanged = 2,

    /// <summary>The server has no dynamic catalog.</summary>
    DynamicClusterDisabled = 3,

    /// <summary>The request targets another cluster.</summary>
    ClusterIdMismatch = 4,

    /// <summary>No published catalog map is available.</summary>
    CatalogNotReady = 5,

    /// <summary>This node lacks confirmed catalog leadership.</summary>
    NotCatalogLeader = 6,

    /// <summary>The catalog read barrier failed.</summary>
    QuorumUnavailable = 7,

    /// <summary>The expected catalog revision no longer matches.</summary>
    RevisionChanged = 8,

    /// <summary>The expected policy revision no longer matches.</summary>
    PolicyRevisionChanged = 9,

    /// <summary>Placement settings are outside the allowed bounds.</summary>
    InvalidPolicy = 10,

    /// <summary>The node, incarnation or join operation does not match an active admission.</summary>
    InvalidAdmission = 11,

    /// <summary>The node already has a placement budget.</summary>
    AlreadyEnrolled = 12,

    /// <summary>The requested budget cannot be admitted.</summary>
    InvalidBudget = 13,

    /// <summary>The replicated catalog refused the edit.</summary>
    ChangeRefused = 14,

    /// <summary>The operation is recorded and still in progress.</summary>
    Accepted = 15,

    /// <summary>Retained evidence establishes the terminal effect.</summary>
    Completed = 16,

    /// <summary>The catalog recorded a blocking condition. Check the operation reason and terminal revision before waiting.</summary>
    Blocked = 17,

    /// <summary>The supplied operation or group identity is bound to different work.</summary>
    OperationConflict = 18,

    /// <summary>The operation identity, target or initial voter set is invalid.</summary>
    InvalidRequest = 19,

    /// <summary>The removal identity does not match an admitted volume.</summary>
    InvalidIdentity = 20,

    /// <summary>Another placement transition must finish first.</summary>
    PlacementBusy = 21,

    /// <summary>The remaining hosts cannot safely accommodate the data replicas.</summary>
    InsufficientDataCapacity = 22,

    /// <summary>No admitted node can take over the metadata vote.</summary>
    NoMetadataReplacement = 23,

    /// <summary>The cluster format does not support this command.</summary>
    CapabilityUnavailable = 24,

    /// <summary>The retained history has no room for a new operation.</summary>
    HistoryFull = 25,
}
