#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Outcome of a cluster management query.</summary>
public enum ReadStatus
{
    /// <summary>The requested view is available.</summary>
    Success = 0,

    /// <summary>The server is running without a range catalog.</summary>
    DynamicClusterDisabled = 1,

    /// <summary>The expected cluster identifier differs from the running cluster.</summary>
    ClusterIdMismatch = 2,

    /// <summary>No published map is available for confirmation.</summary>
    CatalogNotReady = 3,

    /// <summary>The reporting node cannot confirm leadership of the catalog.</summary>
    NotCatalogLeader = 4,

    /// <summary>The required quorum barrier did not complete.</summary>
    QuorumUnavailable = 5,

    /// <summary>The page size, filter or continuation is invalid for this read.</summary>
    InvalidPage = 6,

    /// <summary>The pinned revision is unavailable. Discard earlier pages and restart.</summary>
    RevisionChanged = 7,

    /// <summary>The full projection exceeds the record limit. Request pages at the returned revision.</summary>
    ProjectionTooLarge = 8,

    /// <summary>No retained evidence matches the reference. This does not establish a rejection or expiry.</summary>
    OperationUnknown = 9,

    /// <summary>The supplied operation reference is malformed.</summary>
    InvalidOperationReference = 10,

    /// <summary>The selected member or group is absent at the confirmed revision.</summary>
    NotFound = 11,
}
