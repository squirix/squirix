using System;
using System.Collections.Generic;
using JetBrains.Annotations;

namespace Squirix.ProtocolModel;

/// <summary>Checks the single-key projection of a transfer against both independent state machines.</summary>
[UsedImplicitly]
internal static class OccupiedRangeReplay
{
    internal static bool Verify(
        IEnumerable<GeometrySpan> initial,
        GeometryPlan expected,
        RangeGrantMove grant,
        IEnumerable<OccupiedBoundary> history,
        int expectedCount)
    {
        if (expected.Action != GeometryAction.Move || grant.Key is not { Length: > 0 } key ||
            grant.Attempt != expected.Attempt || grant.Donor != expected.Parent.Owner ||
            grant.Recipient != expected.Successor.Owner || grant.Units != 1)
            return false;

        var geometry = new RangeGeometryTrace(initial);
        var charges = new RangeGrantTrace(grant.Cache, 1, grant.Configuration, grant.Donor, key);
        return CheckHistory(expected, grant, history, expectedCount, geometry, charges, key);
    }

    private static bool CheckHistory(
        GeometryPlan expected,
        RangeGrantMove grant,
        IEnumerable<OccupiedBoundary> history,
        int expectedCount,
        RangeGeometryTrace geometry,
        RangeGrantTrace charges,
        string key)
    {
        var count = 0;
        var debited = false;
        var finished = false;
        var committed = false;
        foreach (var boundary in history)
        {
            var item = boundary.Geometry;
            if (item.Plan != null && item.Plan != expected)
                return false;

            if (!geometry.Observe(item))
                return false;

            if (!ApplyEffects(boundary, grant, charges, debited))
                return false;

            debited |= item.Step == GeometryStep.Fence;
            committed |= item.Step == GeometryStep.Decide;
            finished |= item.Step == GeometryStep.Finish;
            if ((geometry.CanServe(expected.Parent) && !charges.Owns(grant.Donor, key)) ||
                (geometry.CanServe(expected.Successor) && !charges.Owns(grant.Recipient, key)))
                return false;

            count++;
        }

        return finished && count == expectedCount && charges.Transit == 0 &&
            charges.Owns(committed ? grant.Recipient : grant.Donor, key);
    }

    private static bool ApplyEffects(OccupiedBoundary boundary, RangeGrantMove grant, RangeGrantTrace charges, bool debited)
    {
        ReadOnlySpan<RangeGrantStep> required = boundary.Geometry.Step switch
        {
            GeometryStep.Reserve => [RangeGrantStep.Reserve],
            GeometryStep.Fence => [RangeGrantStep.Freeze, RangeGrantStep.Debit],
            GeometryStep.Seal => [RangeGrantStep.Seal],
            GeometryStep.Decide => [RangeGrantStep.Commit],
            GeometryStep.Activate => [RangeGrantStep.Credit],
            GeometryStep.Abort => [RangeGrantStep.Abort],
            GeometryStep.Unfreeze when debited => [RangeGrantStep.Refund],
            _ => [],
        };

        if (boundary.Grant != (required.IsEmpty ? null : grant) || !required.SequenceEqual(boundary.Effects))
            return false;

        foreach (var effect in required)
        {
            if (!charges.Apply(grant, effect))
                return false;
        }

        return true;
    }
}
