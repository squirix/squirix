using System;

namespace Squirix.ProtocolModel;

internal sealed record GeometryPlan(
    Guid Attempt,
    GeometryAction Action,
    GeometrySpan Parent,
    GeometrySpan? Neighbor,
    GeometrySpan Successor,
    GeometrySpan? Right,
    ulong SourceConfiguration,
    ulong TargetConfiguration);
