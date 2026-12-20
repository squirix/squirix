namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Commands accepted by the replicated metadata state machine.</summary>
internal enum CatalogOperation
{
    /// <summary>Creates the initial catalog from a checked genesis manifest.</summary>
    Genesis = 1,

    /// <summary>Admits an authenticated peer before the placement controller may use it.</summary>
    Admit = 2,

    /// <summary>Authorizes a stable group ID and its initial voters.</summary>
    DeclareGroup = 3,

    /// <summary>Records the initial data-group quorum proof.</summary>
    GroupReady = 4,

    /// <summary>Publishes the complete initial serving map.</summary>
    PublishSlots = 5,

    /// <summary>Authorizes a nonvoting learner to catch up to an existing group.</summary>
    AssignLearner = 6,

    /// <summary>Records the committed prefix a learner matched.</summary>
    LearnerReady = 7,

    /// <summary>Publishes the final committed voting record for a replacement.</summary>
    LearnerPromoted = 8,

    /// <summary>Orders one conditional slot transfer transition.</summary>
    Transfer = 9,

    /// <summary>Adds an operator-authorized learner to the metadata group.</summary>
    AssignMetadataLearner = 10,

    /// <summary>Commits the metadata prefix held by the nonvoting learner.</summary>
    MetadataLearnerReady = 11,

    /// <summary>Applies an exact range catalog transition.</summary>
    Range = 12,

    /// <summary>Records a placement plan or closes its one pending slot without granting serving authority.</summary>
    PlacementIntent = 13,
}
