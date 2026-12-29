using System;
using System.Collections.Immutable;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
using Squirix.Server.Node.Services;
#endif

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>One retained catalog operation. A record describes domain work independently of its initiator.</summary>
public sealed class Operation
{
#if !SQUIRIX_SERVER
    [JsonConstructor]
    internal Operation(string operationRef, string stage)
    {
        OperationRef = operationRef;
        Stage = stage;
    }
#endif

#if SQUIRIX_SERVER
    internal Operation(in OperationKey key, ulong revision, OperationState status, string stage)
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
#endif

    /// <summary>Gets a value indicating whether the catalog recorded a terminal revision, regardless of outcome.</summary>
    public bool IsTerminal => TerminalRevision != null;

    /// <summary>Gets the persistent cluster identifier.</summary>
    [JsonInclude]
    public Guid ClusterId { get; internal init; }

    /// <summary>Gets the stable URL-safe locator for this record.</summary>
    [JsonInclude]
    public string OperationRef { get; internal init; }

    /// <summary>Gets the operation domain.</summary>
    [JsonInclude]
    public OperationKind Kind { get; internal init; }

    /// <summary>Gets the durable identifier in this domain, including system-generated identifiers.</summary>
    [JsonInclude]
    public Guid OperationId { get; internal init; }

    /// <summary>Gets the revision at which the operation was observed.</summary>
    [JsonInclude]
    public ulong CatalogRevision { get; internal init; }

    /// <summary>Gets the catalog index accepting this operation.</summary>
    [JsonInclude]
    public ulong AcceptedRevision { get; internal init; }

    /// <summary>Gets the index recording the terminal outcome or final cleanup, when retained.</summary>
    [JsonInclude]
    public ulong? TerminalRevision { get; internal init; }

    /// <summary>Gets the outcome supported by durable evidence.</summary>
    [JsonInclude]
    public OperationState Status { get; internal init; }

    /// <summary>Gets the domain stage at this revision.</summary>
    [JsonInclude]
    public string Stage { get; internal init; }

    /// <summary>Gets the recorded reason or current obstacle, when known.</summary>
    [JsonInclude]
    public string? Reason { get; internal init; }

    /// <summary>Gets the affected data group, if any.</summary>
    [JsonInclude]
    public Guid? GroupId { get; internal init; }

    /// <summary>Gets the destination of an expansion or placement plan.</summary>
    [JsonInclude]
    public Guid? TargetGroupId { get; internal init; }

    /// <summary>Gets the replacement candidate or the node being removed.</summary>
    [JsonInclude]
    public string? NodeId { get; internal init; }

    /// <summary>Gets the original volume identity of the affected node.</summary>
    [JsonInclude]
    public Guid? Incarnation { get; internal init; }

    /// <summary>Gets the original join identifier, if the node joined after bootstrap.</summary>
    [JsonInclude]
    public Guid? AdmissionId { get; internal init; }

    /// <summary>Gets the voter being replaced.</summary>
    [JsonInclude]
    public string? ReplacedNodeId { get; internal init; }

    /// <summary>Gets the original volume identity of the replaced voter.</summary>
    [JsonInclude]
    public Guid? ReplacedIncarnation { get; internal init; }

    /// <summary>Gets the outstanding removal steps, including metadata.</summary>
    [JsonInclude]
    public int? RemainingGroups { get; internal init; }

    /// <summary>Gets the preferred leader in the original declaration.</summary>
    [JsonInclude]
    public string? PreferredLeaderId { get; internal init; }

    /// <summary>Gets the original declaration voters, otherwise empty.</summary>
    [JsonInclude]
    public ImmutableArray<string> VoterIds { get; internal init; } = [];

    /// <summary>Gets a value indicating whether the declared group has entered drainage.</summary>
    [JsonInclude]
    public bool IsDraining { get; internal init; }

    /// <summary>Gets a value indicating whether the declared group has been retired.</summary>
    [JsonInclude]
    public bool IsRetired { get; internal init; }

    /// <summary>Gets the planner action, if applicable.</summary>
    [JsonInclude]
    public PlacementPlan? Placement { get; internal init; }

    /// <summary>Gets the observed election winner for a closed placement action.</summary>
    [JsonInclude]
    public string? WinnerNodeId { get; internal init; }

    /// <summary>Gets the observed election term for a closed placement action.</summary>
    [JsonInclude]
    public ulong? ElectionTerm { get; internal init; }

    /// <summary>Gets the recorded handoff attempt, if applicable.</summary>
    [JsonInclude]
    public RangeTransition? RangeChange { get; internal init; }

    /// <summary>Gets the voting configuration bound to a leadership transfer.</summary>
    [JsonInclude]
    public ulong? VotingConfigurationIndex { get; internal init; }

    /// <summary>Gets the reference of the separate placement action proposed by this evaluation.</summary>
    [JsonInclude]
    public string? PlacementOperationRef { get; internal init; }
}
