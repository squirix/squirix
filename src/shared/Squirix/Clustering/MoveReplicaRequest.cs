using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Starts a nonvoting learner to replace one data group voter.</summary>
public sealed class MoveReplicaRequest
{
    /// <summary>Gets the expected cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the stable operation identifier reused on retries.</summary>
    [JsonRequired]
    public Guid OperationId { get; init; } = Guid.NewGuid();

    /// <summary>Gets the catalog revision required for new work.</summary>
    public required ulong ExpectedCatalogRevision { get; init; }

    /// <summary>Gets the data group identifier.</summary>
    public required Guid GroupId { get; init; }

    /// <summary>Gets the enrolled node that will catch up before promotion.</summary>
    public required NodeReference Target { get; init; }

    /// <summary>Gets the join operation identifier of the target.</summary>
    public required Guid AdmissionId { get; init; }

    /// <summary>Gets the current voter to replace after catch-up.</summary>
    public required NodeReference ReplacedVoter { get; init; }
}
