using System;
using System.Collections.Immutable;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

/// <summary>One retained catalog operation. A record describes domain work independently of its initiator.</summary>
public sealed class ClusterOperation
{
    internal ClusterOperation(in OperationKey key, ulong revision, ClusterOperationStatus status, string stage)
    {
        ClusterId = key.ClusterId;
        OperationRef = key.Encode();
        Kind = key.Kind;
        OperationId = key.Id;
        CatalogRevision = revision;
        AcceptedRevision = key.Accepted;
        Status = status;
        Stage = stage;
    }

    /// <summary>Gets the persistent cluster identifier.</summary>
    public Guid ClusterId { get; }

    /// <summary>Gets the stable URL-safe locator for this record.</summary>
    public string OperationRef { get; }

    /// <summary>Gets the operation domain.</summary>
    public ClusterOperationKind Kind { get; }

    /// <summary>Gets the durable identifier in this domain, including system-generated identifiers.</summary>
    public Guid OperationId { get; }

    /// <summary>Gets the revision at which the operation was observed.</summary>
    public ulong CatalogRevision { get; }

    /// <summary>Gets the catalog index accepting this operation.</summary>
    public ulong AcceptedRevision { get; }

    /// <summary>Gets the index recording the terminal outcome or final cleanup, when retained.</summary>
    public ulong? TerminalRevision { get; internal init; }

    /// <summary>Gets the outcome supported by durable evidence.</summary>
    public ClusterOperationStatus Status { get; }

    /// <summary>Gets the domain stage at this revision.</summary>
    public string Stage { get; }

    /// <summary>Gets the recorded reason or current obstacle, when known.</summary>
    public string? Reason { get; internal init; }

    /// <summary>Gets the affected data group, if any.</summary>
    public Guid? GroupId { get; internal init; }

    /// <summary>Gets the destination of an expansion or placement plan.</summary>
    public Guid? TargetGroupId { get; internal init; }

    /// <summary>Gets the replacement candidate or the node being removed.</summary>
    public string? NodeId { get; internal init; }

    /// <summary>Gets the original volume identity of the affected node.</summary>
    public Guid? Incarnation { get; internal init; }

    /// <summary>Gets the original join identifier, if the node joined after bootstrap.</summary>
    public Guid? AdmissionId { get; internal init; }

    /// <summary>Gets the voter being replaced.</summary>
    public string? ReplacedNodeId { get; internal init; }

    /// <summary>Gets the original volume identity of the replaced voter.</summary>
    public Guid? ReplacedIncarnation { get; internal init; }

    /// <summary>Gets the outstanding removal steps, including metadata.</summary>
    public int? RemainingGroups { get; internal init; }

    /// <summary>Gets the preferred leader in the original declaration.</summary>
    public string? PreferredLeaderId { get; internal init; }

    /// <summary>Gets the original declaration voters, otherwise empty.</summary>
    public ImmutableArray<string> VoterIds { get; internal init; } = [];

    /// <summary>Gets a value indicating whether the declared group has entered drainage.</summary>
    public bool IsDraining { get; internal init; }

    /// <summary>Gets a value indicating whether the declared group has been retired.</summary>
    public bool IsRetired { get; internal init; }

    /// <summary>Gets the planner action, if applicable.</summary>
    public PlacementPlan? Placement { get; internal init; }

    /// <summary>Gets the observed election winner for a closed placement action.</summary>
    public string? WinnerNodeId { get; internal init; }

    /// <summary>Gets the observed election term for a closed placement action.</summary>
    public ulong? ElectionTerm { get; internal init; }

    /// <summary>Gets the recorded handoff attempt, if applicable.</summary>
    public RangeTransition? RangeChange { get; internal init; }

    /// <summary>Gets the voting configuration bound to a leadership transfer.</summary>
    public ulong? VotingConfigurationIndex { get; internal init; }

    /// <summary>Gets the reference of the separate placement action proposed by this evaluation.</summary>
    public string? PlacementOperationRef { get; internal init; }
}
