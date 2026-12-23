namespace Squirix.ProtocolModel;

/// <summary>One observed applied boundary and the grant facts observed in that same boundary.</summary>
/// <param name="Geometry">Applied transition.</param>
/// <param name="Grant">Grant associated with this transition.</param>
/// <param name="Effects">Ordered grant effects.</param>
internal sealed record OccupiedBoundary(
    RangeGeometryEvent Geometry,
    RangeGrantMove? Grant,
    params RangeGrantStep[] Effects);
