using System;
using System.Text.Json.Serialization;

#if SQUIRIX_SERVER
namespace Squirix.Server.Clustering;
#else
namespace Squirix.Clustering;
#endif

/// <summary>A local invalidation. Refresh affected facts before making placement decisions.</summary>
public sealed partial class ChangeEvent
{
    /// <summary>Gets the observed change or a request for a new snapshot.</summary>
    [JsonInclude]
    public EventKind Kind { get; internal init; }

    /// <summary>Gets the resume position, or null when a new snapshot is required.</summary>
    [JsonInclude]
    public string? Cursor { get; internal set; }

    /// <summary>Gets the persistent cluster identity.</summary>
    [JsonInclude]
    public Guid ClusterId { get; internal init; }

    /// <summary>Gets the node that sampled the change.</summary>
    [JsonInclude]
    public string ReportingNodeId { get; internal init; }

    /// <summary>Gets the reporting volume identity.</summary>
    [JsonInclude]
    public Guid ReportingIncarnation { get; internal init; }

    /// <summary>Gets the local observation time.</summary>
    [JsonInclude]
    public DateTimeOffset ObservedAtUtc { get; internal init; }

    /// <summary>Gets the related catalog index when known.</summary>
    [JsonInclude]
    public ulong? CatalogRevision { get; internal init; }

    /// <summary>Gets the affected data group, if applicable.</summary>
    [JsonInclude]
    public Guid? GroupId { get; internal init; }

    /// <summary>Gets the affected member, if applicable.</summary>
    [JsonInclude]
    public string? NodeId { get; internal init; }

    /// <summary>Gets the associated request or handoff attempt, if known.</summary>
    [JsonInclude]
    public Guid? OperationId { get; internal init; }

    /// <summary>Gets the retained operation reference when the catalog has recorded one.</summary>
    [JsonInclude]
    public string? OperationRef { get; internal init; }

    /// <summary>Gets the affected range, if applicable.</summary>
    [JsonInclude]
    public Guid? RangeId { get; internal init; }

    /// <summary>Gets the observed term, if known.</summary>
    [JsonInclude]
    public ulong? Term { get; internal init; }
}
