namespace Squirix.Server;

/// <summary>Supported operations and projection limits for the current management surface.</summary>
/// <remarks>Support does not establish caller authorization, leadership, quorum availability or placement eligibility.</remarks>
public sealed class ClusterCapabilities
{
    internal const int PageLimit = 500;
    internal const int ProjectionLimit = 4096;

    internal ClusterCapabilities(bool enabled, bool readOnly = false, bool events = true, bool transfers = false, bool evaluations = false)
    {
        SupportsRebalance = enabled && !readOnly && evaluations;
        SupportsLeadershipTransfer = enabled && !readOnly && transfers;
        SupportsNodeRemoval = enabled && !readOnly;
        SupportsGroupChanges = enabled && !readOnly;
        SupportsPlacementChanges = enabled && !readOnly;
        SupportsEvents = enabled && events;
        SupportsTopology = enabled;
        SupportsSnapshots = enabled;
        SupportsPaging = enabled;
        SupportsOperationHistory = enabled;
        SupportsCatalogQuorum = enabled;
    }

    /// <summary>Gets a value indicating whether the embedded facade supports node evacuation and retirement.</summary>
    public bool SupportsNodeRemoval { get; }

    /// <summary>Gets a value indicating whether embedded group declaration, replica moves and range expansion are supported.</summary>
    public bool SupportsGroupChanges { get; }

    /// <summary>Gets a value indicating whether embedded policy edits and host enrollment are supported.</summary>
    public bool SupportsPlacementChanges { get; }

    /// <summary>Gets a value indicating whether this surface supports resumable cluster events.</summary>
    public bool SupportsEvents { get; }

    /// <summary>Gets a value indicating whether the server supports topology reads.</summary>
    public bool SupportsTopology { get; }

    /// <summary>Gets a value indicating whether the server supports snapshot reads.</summary>
    public bool SupportsSnapshots { get; }

    /// <summary>Gets a value indicating whether members, groups and ranges can be read in pages.</summary>
    public bool SupportsPaging { get; }

    /// <summary>Gets a value indicating whether retained catalog operations can be listed and looked up.</summary>
    public bool SupportsOperationHistory { get; }

    /// <summary>Gets a value indicating whether callers can request a catalog read barrier, regardless of current quorum availability.</summary>
    public bool SupportsCatalogQuorum { get; }

    /// <summary>Gets the maximum number of items in one page.</summary>
    public int MaxPageSize { get; } = PageLimit;

    /// <summary>Gets the combined catalog record limit before a full view requires paging.</summary>
    public int MaxProjectionSize { get; } = ProjectionLimit;

    /// <summary>Gets a value indicating whether manual data group elections can be requested.</summary>
    public bool SupportsLeadershipTransfer { get; }

    /// <summary>Gets a value indicating whether callers can request a single placement evaluation.</summary>
    public bool SupportsRebalance { get; }
}
