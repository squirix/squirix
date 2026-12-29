#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Local invalidations. Only committed evidence identifies a specific catalog transition.</summary>
public enum EventKind
{
    /// <summary>A newer catalog checkpoint is visible.</summary>
    CatalogChanged = 0,

    /// <summary>A volume was admitted.</summary>
    MemberAdmitted = 1,

    /// <summary>A volume was permanently excluded.</summary>
    MemberRetired = 2,

    /// <summary>A group was authorized.</summary>
    GroupDeclared = 3,

    /// <summary>Group readiness was committed.</summary>
    GroupReady = 4,

    /// <summary>A learner assignment was committed.</summary>
    LearnerAssigned = 5,

    /// <summary>A voting configuration was committed.</summary>
    VotersChanged = 6,

    /// <summary>Local evidence of leadership or quorum contact changed.</summary>
    LeadershipChanged = 7,

    /// <summary>A policy edit was committed.</summary>
    PolicyChanged = 8,

    /// <summary>Retained operation evidence advanced.</summary>
    OperationProgress = 9,

    /// <summary>A handoff was published.</summary>
    OwnershipPublished = 10,

    /// <summary>A split was published.</summary>
    RangeSplit = 11,

    /// <summary>A merge was published.</summary>
    RangeMerged = 12,

    /// <summary>Local observation coverage was exhausted.</summary>
    ResyncRequired = 13,
}
