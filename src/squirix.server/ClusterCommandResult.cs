using System;
using System.Diagnostics.CodeAnalysis;

namespace Squirix.Server;

/// <summary>Evidence for a command. Reconcile an unknown outcome with a confirmed read before retrying.</summary>
public sealed class ClusterCommandResult
{
    internal ClusterCommandResult(ClusterCommandCode code, Guid? clusterId = null, ulong? revision = null, ulong? changeRevision = null)
    {
        Code = code;
        ClusterId = clusterId;
        CatalogRevision = revision;
        ChangeRevision = changeRevision;
        Outcome = code switch
        {
            ClusterCommandCode.Applied or ClusterCommandCode.Unchanged => ClusterCommandOutcome.Completed,
            ClusterCommandCode.Unknown => ClusterCommandOutcome.Unknown,
            _ => ClusterCommandOutcome.Rejected,
        };
    }

    internal ClusterCommandResult(ClusterOperation operation)
    {
        Operation = operation;
        ClusterId = operation.ClusterId;
        CatalogRevision = operation.CatalogRevision;
        Code = operation.Status switch
        {
            ClusterOperationStatus.Unknown => ClusterCommandCode.Unknown,
            ClusterOperationStatus.Completed => ClusterCommandCode.Completed,
            ClusterOperationStatus.Rejected => ClusterCommandCode.ChangeRefused,
            ClusterOperationStatus.Blocked => ClusterCommandCode.Blocked,
            ClusterOperationStatus.Accepted => ClusterCommandCode.Accepted,
            _ => throw new ArgumentOutOfRangeException(nameof(operation)),
        };
        Outcome = Code switch
        {
            ClusterCommandCode.Unknown => ClusterCommandOutcome.Unknown,
            ClusterCommandCode.Completed => ClusterCommandOutcome.Completed,
            ClusterCommandCode.ChangeRefused => ClusterCommandOutcome.Rejected,
            _ => ClusterCommandOutcome.Accepted,
        };
    }

    /// <summary>Gets the retained operation, including its stable reference and affected group, when the catalog retained a decision.</summary>
    public ClusterOperation? Operation { get; }

    /// <summary>Gets removal progress or a preflight refusal when the catalog evaluated a removal request.</summary>
    public SquirixNodeRemovalStatus? RemovalStatus { get; internal init; }

    /// <summary>Gets a value indicating whether the command was accepted or completed.</summary>
    /// <remarks>
    /// Acceptance alone does not establish the requested effect. Inspect <see cref="Operation"/> for the recorded stage and
    /// terminal revision. A policy edit can succeed without an operation reference.
    /// </remarks>
    [MemberNotNullWhen(true, nameof(ClusterId), nameof(CatalogRevision))]
    public bool IsSuccess => Outcome is ClusterCommandOutcome.Completed or ClusterCommandOutcome.Accepted && ClusterId != null && CatalogRevision != null;

    /// <summary>Gets the outcome established for this request.</summary>
    public ClusterCommandOutcome Outcome { get; }

    /// <summary>Gets the reason for the outcome.</summary>
    public ClusterCommandCode Code { get; }

    /// <summary>Gets the actual cluster identifier when available.</summary>
    public Guid? ClusterId { get; }

    /// <summary>Gets the observed catalog revision when available.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets the index of the change made by this request, or null for a no-op or unproven change.</summary>
    public ulong? ChangeRevision { get; }
}
