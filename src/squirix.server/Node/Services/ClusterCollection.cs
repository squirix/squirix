namespace Squirix.Server.Node.Services;

internal enum ClusterCollection
{
    /// <summary>Full published topology.</summary>
    Topology = 0,

    /// <summary>Full snapshot with progress.</summary>
    Snapshot = 1,

    /// <summary>Active admissions.</summary>
    Nodes = 2,

    /// <summary>Metadata and data groups.</summary>
    Groups = 3,

    /// <summary>Published intervals.</summary>
    Ranges = 4,
}
