using System;
using System.Collections.Generic;

namespace Squirix.ProtocolModel;

/// <summary>Checks an ordered projection of a single cluster. Durable facts survive crashes, serving readiness does not.</summary>
internal sealed class RangeGeometryTrace
{
    internal static readonly UInt128 End = (UInt128)ulong.MaxValue + 1;
    internal static readonly Guid Catalog = Guid.AllBitsSet;
    private readonly Dictionary<Guid, GeometrySpan> _map = [];
    private readonly Dictionary<Guid, Group> _groups = [];
    private readonly Dictionary<Guid, Pending> _pending = [];
    private readonly HashSet<Guid> _plans = [];
    private readonly HashSet<Guid> _ids = [];
    private long _sequence;
    private bool _paused;

    internal RangeGeometryTrace(IEnumerable<GeometrySpan> initial)
    {
        _groups.Add(Catalog, new Group { Ready = true });
        UInt128 cursor = 0;
        foreach (var span in initial)
        {
            if (span.Start != cursor || span.Start >= span.End || span.End > End ||
                span.Epoch == 0 || span.Owner == Catalog || span.Owner == Guid.Empty || span.Id == Guid.Empty || !_ids.Add(span.Id))
                throw new ArgumentException("Invalid range cover.", nameof(initial));

            cursor = span.End;
            _map.Add(span.Id, span);
            _ = _groups.TryAdd(span.Owner, new Group { Ready = true });
        }

        if (cursor != End)
            throw new ArgumentException("Incomplete cover.", nameof(initial));
    }

    internal static bool Replay(
        IEnumerable<GeometrySpan> initial,
        IEnumerable<RangeGeometryEvent> history,
        long expectedEvents,
        bool requireDrained)
    {
        var trace = new RangeGeometryTrace(initial);
        foreach (var item in history)
        {
            if (!trace.Observe(item))
                return false;
        }

        return expectedEvents > 0 && trace._sequence == expectedEvents && (!requireDrained || trace._pending.Count == 0);
    }

    internal bool Observe(RangeGeometryEvent item)
    {
        var lifecycle = item.Step is GeometryStep.Create or GeometryStep.Ready or GeometryStep.Retire or GeometryStep.Reconfigure;
        var catalog = _groups[Catalog];
        if (lifecycle && (catalog.Down || item.CatalogTerm != catalog.Term || item.CatalogIndex <= catalog.Applied))
            return false;

        if (item.Sequence != _sequence + 1 || item.Group == Guid.Empty || !Apply(item))
            return false;

        if (lifecycle)
            catalog.Applied = item.CatalogIndex;
        _sequence = item.Sequence;
        return true;
    }

    internal bool CanServe(in GeometrySpan span)
    {
        if (!_groups.TryGetValue(span.Owner, out var group) || !group.Ready || group.Down || group.Retired)
            return false;

        foreach (var pending in _pending.Values)
        {
            var plan = pending.Plan;
            if (pending.Step is GeometryStep.Reserve or GeometryStep.Unfreeze)
                continue;

            if (span == plan.Parent || span == plan.Neighbor)
                return false;

            if (span == plan.Successor || span == plan.Right)
                return pending.Step is GeometryStep.Activate or GeometryStep.Publish or GeometryStep.Release;
        }

        return _map.TryGetValue(span.Id, out var actual) && actual == span;
    }

    private static bool CanAdvance(RangeGeometryEvent item, GeometryPlan plan, GeometryStep prior)
    {
        var source = plan.Parent.Owner;
        var target = plan.Successor.Owner;
        var move = plan.Action == GeometryAction.Move;
        return item.Step switch
        {
            GeometryStep.Fence => item.Group == source && prior == GeometryStep.Reserve,
            GeometryStep.Seal => move && item.Group == target && prior == GeometryStep.Fence && item.Recoverable,
            GeometryStep.Decide => item.Group == Catalog && prior == (move ? GeometryStep.Seal : GeometryStep.Fence),
            GeometryStep.Activate => item.Group == target && prior == GeometryStep.Decide && item.Recoverable,
            GeometryStep.Publish => item.Group == Catalog && move && prior == GeometryStep.Activate,
            GeometryStep.Release => item.Group == source && prior == (move ? GeometryStep.Publish : GeometryStep.Activate),
            GeometryStep.Abort => item.Group == Catalog && prior < GeometryStep.Decide,
            GeometryStep.Unfreeze => item.Group == source && prior == GeometryStep.Abort,
            GeometryStep.Finish => item.Group == Catalog && prior is GeometryStep.Release or GeometryStep.Unfreeze,
            _ => false,
        };
    }

    private bool Apply(RangeGeometryEvent item)
    {
        if (item.Step == GeometryStep.Create)
            return item.Configuration == 1 && _groups.TryAdd(item.Group, new Group());

        if (!_groups.TryGetValue(item.Group, out var group) || group.Retired || item.Configuration != group.Configuration)
            return false;

        if (item.Step == GeometryStep.Recover)
        {
            if (!group.Down || !item.Recoverable || item.Term <= group.Term || item.Applied < group.Applied)
                return false;

            group.Down = false;
            group.Term = item.Term;
            group.Applied = item.Applied;
            return true;
        }

        return !group.Down && ApplyActive(item, group);
    }

    private bool ApplyActive(RangeGeometryEvent item, Group group)
    {
        switch (item.Step)
        {
            case GeometryStep.Pause:
            case GeometryStep.Resume:
                if (item.Group != Catalog || item.Term != group.Term || item.Applied <= group.Applied ||
                    item.Plan != null || item.Authority != null)
                    return false;
                _paused = item.Step == GeometryStep.Pause;
                group.Applied = item.Applied;
                return true;
            case GeometryStep.Crash:
                group.Down = true;
                return true;
            case GeometryStep.Ready:
                if (group.Ready || !item.Recoverable)
                    return false;
                group.Ready = true;
                return true;
            case GeometryStep.Reconfigure:
                if (!group.Ready || Busy(item.Group) || group.Configuration == ulong.MaxValue)
                    return false;
                group.Configuration++;
                return true;
            case GeometryStep.Retire:
                if (item.Group == Catalog || Busy(item.Group) || OwnsRange(item.Group))
                    return false;
                group.Retired = true;
                return true;
            case GeometryStep.Serve:
                return item.Term == group.Term && item.Applied == group.Applied && item.Authority is { } span && span.Owner == item.Group && CanServe(in span);
            case GeometryStep.Create:
            case GeometryStep.Recover:
                return false;
            case GeometryStep.Reserve:
            case GeometryStep.Fence:
            case GeometryStep.Seal:
            case GeometryStep.Decide:
            case GeometryStep.Activate:
            case GeometryStep.Publish:
            case GeometryStep.Release:
            case GeometryStep.Abort:
            case GeometryStep.Unfreeze:
            case GeometryStep.Finish:
                return ApplyPlan(item, group);
            default:
                return false;
        }
    }

    private bool ApplyPlan(RangeGeometryEvent item, Group group)
    {
        if (!group.Ready || item.Plan is not { } plan || item.Term != group.Term || item.Applied <= group.Applied)
            return false;

        if (!Advance(item, plan))
            return false;
        group.Applied = item.Applied;
        return true;
    }

    private bool OwnsRange(Guid id)
    {
        foreach (var span in _map.Values)
        {
            if (span.Owner == id)
                return true;
        }

        return false;
    }

    private bool Busy(Guid id)
    {
        foreach (var pending in _pending.Values)
        {
            if (pending.Plan.Parent.Owner == id || pending.Plan.Successor.Owner == id)
                return true;
        }

        return false;
    }

    private bool Advance(RangeGeometryEvent item, GeometryPlan plan)
    {
        if (item.Step == GeometryStep.Reserve)
            return !_paused && item.Group == Catalog && Reserve(plan);

        if (!_pending.TryGetValue(plan.Attempt, out var pending) || pending.Plan != plan)
            return false;

        if (!CanAdvance(item, plan, pending.Step))
            return false;

        if (item.Step == GeometryStep.Finish)
            return _pending.Remove(plan.Attempt);

        if (item.Step == GeometryStep.Publish || (item.Step == GeometryStep.Decide && plan.Action != GeometryAction.Move))
            Publish(plan);

        pending.Step = item.Step;
        return true;
    }

    private void Publish(GeometryPlan plan)
    {
        _ = _map.Remove(plan.Parent.Id);
        if (plan.Neighbor is { } sibling)
            _ = _map.Remove(sibling.Id);
        _map.Add(plan.Successor.Id, plan.Successor);
        if (plan.Right is { } right)
            _map.Add(right.Id, right);
    }

    private bool Reserve(GeometryPlan plan)
    {
        var parent = plan.Parent;
        var next = plan.Successor;
        if (plan.Attempt == Guid.Empty || _plans.Contains(plan.Attempt) ||
            !_map.TryGetValue(parent.Id, out var actual) || actual != parent ||
            next.Owner == Catalog || _groups[parent.Owner].Down || next.Start != parent.Start || next.Epoch <= parent.Epoch || next.Id == Guid.Empty || _ids.Contains(next.Id) ||
            _groups[parent.Owner].Configuration != plan.SourceConfiguration ||
            !_groups.TryGetValue(next.Owner, out var group) || !group.Ready || group.Retired || group.Down ||
            group.Configuration != plan.TargetConfiguration)
            return false;

        if (!ValidShape(plan, out var end))
            return false;

        foreach (var pending in _pending.Values)
        {
            var held = pending.Plan;
            if (parent.Start < (held.Neighbor?.End ?? held.Parent.End) && held.Parent.Start < end)
                return false;
        }

        _plans.Add(plan.Attempt);
        _ids.Add(next.Id);
        if (plan.Right is { } child)
            _ids.Add(child.Id);
        _pending.Add(plan.Attempt, new Pending(plan));
        return true;
    }

    private bool ValidShape(GeometryPlan plan, out UInt128 end)
    {
        var parent = plan.Parent;
        var next = plan.Successor;
        end = parent.End;
        switch (plan.Action)
        {
            case GeometryAction.Split:
                if (plan.Right is not { } right || plan.Neighbor != null ||
                    next.Owner != parent.Owner || right.Owner != next.Owner || next.End != right.Start ||
                    next.End <= parent.Start || next.End >= parent.End || right.End != parent.End ||
                    right.Id == Guid.Empty || right.Id == next.Id || _ids.Contains(right.Id) || right.Epoch <= parent.Epoch)
                    return false;
                break;
            case GeometryAction.Merge:
                if (plan.Neighbor is not { } other || plan.Right != null ||
                    !_map.TryGetValue(other.Id, out var neighbor) || neighbor != other || other.Owner != parent.Owner ||
                    next.Owner != parent.Owner || parent.End != other.Start || next.End != other.End || next.Epoch <= other.Epoch)
                    return false;
                end = other.End;
                break;
            case GeometryAction.Move:
                if (plan.Neighbor != null || plan.Right != null || next.Owner == parent.Owner || next.End != parent.End)
                    return false;
                break;
            default:
                return false;
        }

        return true;
    }

    private sealed class Group
    {
        internal ulong Configuration { get; set; } = 1;

        internal ulong Term { get; set; } = 1;

        internal ulong Applied { get; set; }

        internal bool Down { get; set; }

        internal bool Ready { get; set; }

        internal bool Retired { get; set; }
    }

    private sealed class Pending
    {
        internal Pending(GeometryPlan plan)
        {
            Plan = plan;
        }

        internal GeometryPlan Plan { get; }

        internal GeometryStep Step { get; set; } = GeometryStep.Reserve;
    }
}
