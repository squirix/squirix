using System;
using System.Diagnostics.CodeAnalysis;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>Evidence for a command. Reconcile an unknown outcome with a confirmed read before retrying.</summary>
public sealed class CommandResult
{
#if !SQUIRIX_SERVER
    [JsonConstructor]
    internal CommandResult()
    {
    }
#endif

    internal CommandResult(CommandCode code, Guid? clusterId = null, ulong? revision = null, ulong? changeRevision = null)
    {
        Code = code;
        ClusterId = clusterId;
        CatalogRevision = revision;
        ChangeRevision = changeRevision;
        Outcome = code switch
        {
            CommandCode.Applied or CommandCode.Unchanged => CommandOutcome.Completed,
            CommandCode.Unknown => CommandOutcome.Unknown,
            _ => CommandOutcome.Rejected,
        };
    }

    internal CommandResult(Operation operation)
    {
        Operation = operation;
        ClusterId = operation.ClusterId;
        CatalogRevision = operation.CatalogRevision;
        Code = operation.Status switch
        {
            OperationState.Unknown => CommandCode.Unknown,
            OperationState.Completed => CommandCode.Completed,
            OperationState.Rejected => CommandCode.ChangeRefused,
            OperationState.Blocked => CommandCode.Blocked,
            OperationState.Accepted => CommandCode.Accepted,
            _ => throw new ArgumentOutOfRangeException(nameof(operation)),
        };
        Outcome = Code switch
        {
            CommandCode.Unknown => CommandOutcome.Unknown,
            CommandCode.Completed => CommandOutcome.Completed,
            CommandCode.Blocked when operation.IsTerminal => CommandOutcome.Rejected,
            CommandCode.ChangeRefused => CommandOutcome.Rejected,
            _ => CommandOutcome.Accepted,
        };
    }

    /// <summary>Gets the original caller-generated identity, even when the reply was lost.</summary>
    [JsonIgnore]
    public Guid? RequestId { get; internal set; }

    /// <summary>Gets the tracked operation identity when known. A placement may differ from the original evaluation.</summary>
    [JsonIgnore]
    public Guid? OperationId => Operation?.OperationId ?? (OperationRef == null ? RequestId : null);

    /// <summary>Gets the exact reference to reconcile, including a placement whose first progress read failed.</summary>
    [JsonIgnore]
    public string? OperationRef => PendingReference ?? Operation?.OperationRef;

    /// <summary>Gets the retained operation, including its stable reference and affected group, when the catalog retained a decision.</summary>
    [JsonInclude]
    public Operation? Operation { get; internal init; }

    /// <summary>Gets removal progress or a preflight refusal when the catalog evaluated a removal request.</summary>
    [JsonInclude]
    public NodeRemovalStatus? RemovalStatus { get; internal init; }

    /// <summary>Gets a value indicating whether completion was confirmed.</summary>
    /// <remarks>
    /// Acceptance alone does not establish the requested effect. Inspect <see cref="Operation"/> for the recorded stage and
    /// terminal revision. A policy edit can succeed without an operation reference.
    /// </remarks>
    [MemberNotNullWhen(true, nameof(ClusterId), nameof(CatalogRevision))]
    public bool IsSuccess => Outcome == CommandOutcome.Completed && ClusterId != null && CatalogRevision != null;

    /// <summary>Gets the outcome established for this request.</summary>
    [JsonInclude]
    public CommandOutcome Outcome { get; internal init; }

    /// <summary>Gets the reason for the outcome.</summary>
    [JsonInclude]
    public CommandCode Code { get; internal init; }

    /// <summary>Gets the actual cluster identifier when available.</summary>
    [JsonInclude]
    public Guid? ClusterId { get; internal init; }

    /// <summary>Gets the observed catalog revision when available.</summary>
    [JsonInclude]
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets the index of the change made by this request, or null for a no-op or unproven change.</summary>
    [JsonInclude]
    public ulong? ChangeRevision { get; internal init; }

    internal string? PendingReference { get; init; }

    internal PageQuery? RecoveryQuery { get; set; }
}
