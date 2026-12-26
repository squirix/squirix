using System;

namespace Squirix.ProtocolModel;

/// <summary>Events describe observed successes. A rejected event invalidates the trace.</summary>
/// <param name="Sequence">One-based observation number.</param>
/// <param name="Step">Observed transition.</param>
/// <param name="Group">Acting group.</param>
/// <param name="Configuration">Group configuration revision.</param>
/// <param name="Plan">Affected plan, if any.</param>
/// <param name="Authority">Range served by the group, if applicable.</param>
/// <param name="Term">Acting term.</param>
/// <param name="Applied">Applied log index.</param>
/// <param name="Recoverable">Whether durable state can be restored.</param>
/// <param name="CatalogTerm">Catalog term for lifecycle changes.</param>
/// <param name="CatalogIndex">Catalog index for lifecycle changes.</param>
internal sealed record RangeGeometryEvent(
    long Sequence,
    GeometryStep Step,
    Guid Group,
    ulong Configuration,
    GeometryPlan? Plan = null,
    GeometrySpan? Authority = null,
    ulong Term = 0,
    ulong Applied = 0,
    bool Recoverable = false,
    ulong CatalogTerm = 0,
    ulong CatalogIndex = 0);
