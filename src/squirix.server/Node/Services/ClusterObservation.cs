using System;
using Squirix.Server.Clustering;

namespace Squirix.Server.Node.Services;

/// <summary>A bounded reference to changed facts, without retaining a checkpoint or command payload.</summary>
/// <param name="Kind">Observed fact.</param>
/// <param name="CatalogRevision">Committed index or local catalog watermark.</param>
/// <param name="GroupId">Affected data group when known.</param>
/// <param name="NodeId">Affected member when known.</param>
/// <param name="OperationId">Related request or handoff attempt.</param>
/// <param name="RangeId">Affected range when known.</param>
/// <param name="Term">Term reported by the source, if applicable.</param>
/// <param name="OperationRef">Stable locator of the retained record, if any.</param>
internal sealed record ClusterObservation(
    EventKind Kind,
    ulong? CatalogRevision,
    Guid? GroupId = null,
    string? NodeId = null,
    Guid? OperationId = null,
    Guid? RangeId = null,
    ulong? Term = null,
    string? OperationRef = null);
