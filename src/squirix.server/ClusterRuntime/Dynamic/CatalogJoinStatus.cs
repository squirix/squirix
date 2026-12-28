namespace Squirix.Server.ClusterRuntime.Dynamic;

/// <summary>Whether the metadata group applied the authenticated admission.</summary>
internal enum CatalogJoinStatus
{
    /// <summary>The required quorum committed and applied the request.</summary>
    Accepted = 1,

    /// <summary>The candidate or request conflicts with the admission policy.</summary>
    Rejected = 2,

    /// <summary>The contacted voter could not obtain an applied decision.</summary>
    Unavailable = 3,
}
