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

    /// <summary>One metadata or data group.</summary>
    Group = 5,

    /// <summary>Catalog details without replica sampling.</summary>
    Details = 6,

    /// <summary>One retained operation.</summary>
    Operation = 7,

    /// <summary>Active and retained operations.</summary>
    Operations = 8,

    /// <summary>Supported operations, including before bootstrap.</summary>
    Capabilities = 9,
}
