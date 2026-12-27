using System;
using Squirix.Server.Node.Services;

namespace Squirix.Server;

/// <summary>A local invalidation. Refresh affected facts before making placement decisions.</summary>
public sealed class ClusterEvent
{
    internal ClusterEvent(ClusterEventLog log, string node, ClusterEventLog.Entry? entry, TimeProvider clock)
    {
        ClusterId = log.ClusterId;
        ReportingNodeId = node;
        ReportingIncarnation = log.Incarnation;
        ObservedAtUtc = entry?.ObservedAtUtc ?? clock.GetUtcNow();
        Cursor = entry?.Cursor;
        var observation = entry?.Observation;
        Kind = observation?.Kind ?? ClusterEventKind.ResyncRequired;
        CatalogRevision = observation?.CatalogRevision;
        GroupId = observation?.GroupId;
        NodeId = observation?.NodeId;
        OperationId = observation?.OperationId;
        RangeId = observation?.RangeId;
        Term = observation?.Term;
    }

    /// <summary>Gets the observed change or a request for a new snapshot.</summary>
    public ClusterEventKind Kind { get; }

    /// <summary>Gets the resume position, or null when a new snapshot is required.</summary>
    public string? Cursor { get; }

    /// <summary>Gets the persistent cluster identity.</summary>
    public Guid ClusterId { get; }

    /// <summary>Gets the node that sampled the change.</summary>
    public string ReportingNodeId { get; }

    /// <summary>Gets the reporting volume identity.</summary>
    public Guid ReportingIncarnation { get; }

    /// <summary>Gets the local observation time.</summary>
    public DateTimeOffset ObservedAtUtc { get; }

    /// <summary>Gets the related catalog index when known.</summary>
    public ulong? CatalogRevision { get; }

    /// <summary>Gets the affected data group, if applicable.</summary>
    public Guid? GroupId { get; }

    /// <summary>Gets the affected member, if applicable.</summary>
    public string? NodeId { get; }

    /// <summary>Gets the associated request or handoff attempt, if known.</summary>
    public Guid? OperationId { get; }

    /// <summary>Gets the affected range, if applicable.</summary>
    public Guid? RangeId { get; }

    /// <summary>Gets the observed term, if known.</summary>
    public ulong? Term { get; }
}
