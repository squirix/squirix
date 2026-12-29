using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Requests leadership for one admitted data voter in a specific group tenure.</summary>
public sealed class TransferLeadershipRequest
{
    /// <summary>Gets the persistent cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the unique operation identifier to reuse on retries.</summary>
    [JsonRequired]
    public Guid OperationId { get; init; } = Guid.NewGuid();

    /// <summary>Gets the data group identifier.</summary>
    public required Guid GroupId { get; init; }

    /// <summary>Gets the expected term of the data leader, or null to use fresh server evidence.</summary>
    public ulong? ExpectedTerm { get; init; }

    /// <summary>Gets the expected stable voting configuration index.</summary>
    public required ulong ExpectedVotingConfigurationIndex { get; init; }

    /// <summary>Gets the preferred voter and its admitted incarnation.</summary>
    public required NodeReference Target { get; init; }
}
