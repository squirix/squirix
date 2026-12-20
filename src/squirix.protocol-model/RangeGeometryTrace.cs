using System;
using System.Collections.Generic;
using System.Linq;

namespace Squirix.ProtocolModel;

/// <summary>Checks an ordered projection of a single cluster. Durable facts survive crashes, serving readiness does not.</summary>
internal sealed class RangeGeometryTrace
{
    internal static readonly UInt128 End = (UInt128)ulong.MaxValue + 1;
    internal static readonly Guid Catalog = new("ffffffff-ffff-ffff-ffff-ffffffffffff");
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
            _groups.TryAdd(span.Owner, new Group { Ready = true });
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

    internal bool CanServe(GeometrySpan span)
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

        if (group.Down)
            return false;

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
                if (item.Group == Catalog || Busy(item.Group) || _map.Values.Any(span => span.Owner == item.Group))
                    return false;
                group.Retired = true;
                return true;
            case GeometryStep.Serve:
                return item.Term == group.Term && item.Applied == group.Applied && item.Authority is { } span && span.Owner == item.Group && CanServe(span);
        }

        if (!group.Ready || item.Plan is not { } plan || item.Term != group.Term || item.Applied <= group.Applied)
            return false;

        if (!Advance(item, plan))
            return false;
        group.Applied = item.Applied;
        return true;
    }

    private bool Busy(Guid id) =>
        _pending.Values.Any(p => p.Plan.Parent.Owner == id || p.Plan.Successor.Owner == id);

    private bool Advance(RangeGeometryEvent item, GeometryPlan plan)
    {
        var source = plan.Parent.Owner;
        var target = plan.Successor.Owner;
        var move = plan.Action == GeometryAction.Move;
        if (item.Step == GeometryStep.Reserve)
            return !_paused && item.Group == Catalog && Reserve(plan);

        if (!_pending.TryGetValue(plan.Attempt, out var pending) || pending.Plan != plan)
            return false;

        var prior = pending.Step;
        switch (item.Step)
        {
            case GeometryStep.Fence when item.Group == source && prior == GeometryStep.Reserve:
            case GeometryStep.Seal when move && item.Group == target && prior == GeometryStep.Fence && item.Recoverable:
                break;
            case GeometryStep.Decide when item.Group == Catalog && prior == (move ? GeometryStep.Seal : GeometryStep.Fence):
                if (!move)
                    Publish(plan);
                break;
            case GeometryStep.Activate when item.Group == target && prior == GeometryStep.Decide && item.Recoverable:
                break;
            case GeometryStep.Publish when item.Group == Catalog && move && prior == GeometryStep.Activate:
                Publish(plan);
                break;
            case GeometryStep.Release when item.Group == source && prior == (move ? GeometryStep.Publish : GeometryStep.Activate):
            case GeometryStep.Abort when item.Group == Catalog && prior < GeometryStep.Decide:
                break;
            case GeometryStep.Unfreeze when item.Group == source && prior == GeometryStep.Abort:
                break;
            case GeometryStep.Finish when item.Group == Catalog && prior is GeometryStep.Release or GeometryStep.Unfreeze:
                return _pending.Remove(plan.Attempt);
            default:
                return false;
        }

        pending.Step = item.Step;
        return true;
    }

    private void Publish(GeometryPlan plan)
    {
        _map.Remove(plan.Parent.Id);
        if (plan.Neighbor is { } sibling)
            _map.Remove(sibling.Id);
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

        var end = parent.End;
        switch (plan.Action)
        {
            case GeometryAction.Split when plan.Right is { } right && plan.Neighbor is null:
                if (next.Owner != parent.Owner || right.Owner != next.Owner || next.End != right.Start ||
                    next.End <= parent.Start || next.End >= parent.End || right.End != parent.End ||
                    right.Id == Guid.Empty || right.Id == next.Id || _ids.Contains(right.Id) || right.Epoch <= parent.Epoch)
                    return false;
                break;
            case GeometryAction.Merge when plan.Neighbor is { } other && plan.Right is null:
                if (!_map.TryGetValue(other.Id, out var neighbor) || neighbor != other || other.Owner != parent.Owner ||
                    next.Owner != parent.Owner || parent.End != other.Start || next.End != other.End || next.Epoch <= other.Epoch)
                    return false;
                end = other.End;
                break;
            case GeometryAction.Move when plan.Neighbor is null && plan.Right is null:
                if (next.Owner == parent.Owner || next.End != parent.End)
                    return false;
                break;
            default:
                return false;
        }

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

    private sealed class Group
    {
        internal ulong Configuration = 1;
        internal ulong Term = 1;
        internal ulong Applied;
        internal bool Down;
        internal bool Ready;
        internal bool Retired;
    }

    private sealed class Pending
    {
        internal Pending(GeometryPlan plan) => Plan = plan;

        internal GeometryPlan Plan { get; }

        internal GeometryStep Step { get; set; } = GeometryStep.Reserve;
    }
}
