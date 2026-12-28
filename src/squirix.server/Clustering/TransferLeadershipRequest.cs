using System;

namespace Squirix.Server.Clustering;

/// <summary>Requests leadership for one admitted data voter in a specific group tenure.</summary>
public sealed class TransferLeadershipRequest
{
    /// <summary>Gets the persistent cluster identifier.</summary>
    public required Guid ClusterId { get; init; }

    /// <summary>Gets the unique operation identifier to reuse on retries.</summary>
    public required Guid OperationId { get; init; }

    /// <summary>Gets the data group identifier.</summary>
    public required Guid GroupId { get; init; }

    /// <summary>Gets the expected term of the current data leader.</summary>
    public required ulong ExpectedTerm { get; init; }

    /// <summary>Gets the expected stable voting configuration index.</summary>
    public required ulong ExpectedVotingConfigurationIndex { get; init; }

    /// <summary>Gets the preferred voter and its admitted incarnation.</summary>
    public required NodeReference Target { get; init; }
}
