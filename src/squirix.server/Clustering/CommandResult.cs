using System;
using System.Diagnostics.CodeAnalysis;

namespace Squirix.Server.Clustering;

/// <summary>Evidence for a command. Reconcile an unknown outcome with a confirmed read before retrying.</summary>
public sealed class CommandResult
{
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
            CommandCode.ChangeRefused => CommandOutcome.Rejected,
            _ => CommandOutcome.Accepted,
        };
    }

    /// <summary>Gets the retained operation, including its stable reference and affected group, when the catalog retained a decision.</summary>
    public Operation? Operation { get; }

    /// <summary>Gets removal progress or a preflight refusal when the catalog evaluated a removal request.</summary>
    public SquirixNodeRemovalStatus? RemovalStatus { get; internal init; }

    /// <summary>Gets a value indicating whether the command was accepted or completed.</summary>
    /// <remarks>
    /// Acceptance alone does not establish the requested effect. Inspect <see cref="Operation"/> for the recorded stage and
    /// terminal revision. A policy edit can succeed without an operation reference.
    /// </remarks>
    [MemberNotNullWhen(true, nameof(ClusterId), nameof(CatalogRevision))]
    public bool IsSuccess => Outcome is CommandOutcome.Completed or CommandOutcome.Accepted && ClusterId != null && CatalogRevision != null;

    /// <summary>Gets the outcome established for this request.</summary>
    public CommandOutcome Outcome { get; }

    /// <summary>Gets the reason for the outcome.</summary>
    public CommandCode Code { get; }

    /// <summary>Gets the actual cluster identifier when available.</summary>
    public Guid? ClusterId { get; }

    /// <summary>Gets the observed catalog revision when available.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets the index of the change made by this request, or null for a no-op or unproven change.</summary>
    public ulong? ChangeRevision { get; }
}
