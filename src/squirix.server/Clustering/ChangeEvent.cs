using System;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Clustering;

public sealed partial class ChangeEvent
{
    internal ChangeEvent(ClusterEventLog log, string node, ClusterEventLog.Entry? entry, TimeProvider clock)
    {
        ClusterId = log.ClusterId;
        ReportingNodeId = node;
        ReportingIncarnation = log.Incarnation;
        ObservedAtUtc = entry?.ObservedAtUtc ?? clock.GetUtcNow();
        Cursor = entry?.Cursor;
        var observation = entry?.Observation;
        Kind = observation?.Kind ?? EventKind.ResyncRequired;
        CatalogRevision = observation?.CatalogRevision;
        GroupId = observation?.GroupId;
        NodeId = observation?.NodeId;
        OperationId = observation?.OperationId;
        OperationRef = observation?.OperationRef;
        RangeId = observation?.RangeId;
        Term = observation?.Term;
    }
}
