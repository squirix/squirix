using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Storage.Replication;

internal sealed partial class RangeTransferReplay
{
    private readonly Dictionary<Guid, RangeGeometryRecord> _geometry = [];

    internal void AppendGeometry(RangeGeometryRecord item, HandoffLogPosition expected)
    {
        var change = item.Change;
        var id = change.Attempt;
        var previous = Geometry(id);
        if (item.Cluster != _cluster || item.Group != _group || change.SourceConfiguration > _configuration || item.Position != expected || !expected.Follows(Last) ||
            _latest.ContainsKey(id) || (previous != null && (!previous.Change.SameAs(change) || previous.Reservation != item.Reservation || previous.Barrier != item.Barrier)))
            throw new InvalidDataException("A geometry record does not match the applied participant.");

        if (previous == null)
            CheckGeometryInterval(change.Parents[0].Start, change.Parents[^1].End);

        var valid = item.Step switch
        {
            RangeGeometryStep.Fence => previous == null,
            RangeGeometryStep.Apply => previous?.Step == RangeGeometryStep.Fence,
            RangeGeometryStep.Release => previous?.Step == RangeGeometryStep.Apply && previous.Decision == item.Decision,
            RangeGeometryStep.Abort => previous == null ? item.Barrier == default : previous.Step == RangeGeometryStep.Fence,
            _ => false,
        };
        if (!valid)
            throw new InvalidDataException("Geometry decisions require an exact, ordered parent barrier.");

        _ = item.Step is RangeGeometryStep.Release or RangeGeometryStep.Abort ? _pins.Remove(id) : _pins.TryAdd(id, expected.Index);
        _geometry[id] = item;
        Last = expected;
    }

    internal RangeGeometryRecord? Geometry(Guid attempt) => _geometry.GetValueOrDefault(attempt);

    internal bool GeometryBlocks(UInt128 start, UInt128 end)
    {
        foreach (var item in _geometry.Values)
        {
            if (item.Step is RangeGeometryStep.Fence or RangeGeometryStep.Apply && item.Change.Parents[0].Start < end && start < item.Change.Parents[^1].End)
                return true;
        }

        return false;
    }

    internal void ValidateGeometry(RangeGroupImage image)
    {
        if (_geometry.Count == 0 && !GeometryHistory.HasSplitTransfer(_latest.Values))
            return;

        // Walk changes backwards. A child absent from today's directory must have left through a
        // later split or full handoff. A return has the same bounds but a fresh identity and epoch.
        var owned = new SortedSet<RangeRoute>(image.Owned, Comparer<RangeRoute>.Create(static (a, b) => a.Start.CompareTo(b.Start)));
        var identities = new HashSet<Guid>();
        foreach (var route in image.Owned)
            _ = identities.Add(route.Id);

        var changes = new List<(ulong Index, Guid Attempt)>(_geometry.Count);
        foreach (var item in _geometry.Values)
        {
            if (item.Step is RangeGeometryStep.Fence or RangeGeometryStep.Apply && image.Configuration != item.Change.SourceConfiguration)
                throw new InvalidDataException("A configuration superseded an active geometry barrier.");
            changes.Add((item.Position.Index, item.Change.Attempt));
        }

        foreach (var transfer in _latest.Values)
        {
            if (transfer.Identity.Through == null && transfer.Step is RangeTransferStep.Retire or RangeTransferStep.Publish)
                changes.Add((transfer.Position.Index, transfer.Identity.Attempt));
        }

        changes.Sort(static (a, b) => b.Index.CompareTo(a.Index));
        foreach (var (_, attempt) in changes)
        {
            if (_geometry.TryGetValue(attempt, out var item))
                GeometryHistory.UndoChange(item, owned, identities);
            else
                GeometryHistory.UndoTransfer(_latest[attempt], owned, identities);
        }
    }

    private void CheckGeometryInterval(UInt128 start, UInt128 end)
    {
        if (GeometryBlocks(start, end))
            throw new InvalidDataException("A geometry barrier already covers the proposed interval.");
        foreach (var active in _pins.Keys)
        {
            if (_latest.TryGetValue(active, out var transfer) && transfer.Identity.Start < end && transfer.Identity.End > start)
                throw new InvalidDataException("A transfer still owns the requested interval.");
        }
    }

    private static class GeometryHistory
    {
        internal static bool HasSplitTransfer(Dictionary<Guid, RangeTransferRecord>.ValueCollection records)
        {
            foreach (var transfer in records)
            {
                if (transfer.Identity.Start != transfer.Identity.Parent.Start && transfer.Step is RangeTransferStep.Publish or RangeTransferStep.Retire)
                    return true;
            }

            return false;
        }

        internal static void UndoChange(RangeGeometryRecord item, SortedSet<RangeRoute> owned, HashSet<Guid> identities)
        {
            var applied = item.Step is RangeGeometryStep.Apply or RangeGeometryStep.Release;
            foreach (var child in item.Change.Successors)
            {
                if (applied)
                {
                    if (!owned.TryGetValue(child, out var actual) || actual != child || !owned.Remove(child))
                        throw new InvalidDataException("A geometry operation lost an exact successor.");
                }
                else if (!identities.Add(child.Id))
                {
                    throw new InvalidDataException("An unpublished child identity was reused.");
                }
            }

            foreach (var parent in item.Change.Parents)
            {
                if (applied)
                    RestoreParent(in parent, owned, identities);
                else if (!owned.TryGetValue(parent, out var actual) || actual != parent)
                    throw new InvalidDataException("An unapplied geometry operation lost its parent.");
            }
        }

        internal static void UndoTransfer(RangeTransferRecord transfer, SortedSet<RangeRoute> owned, HashSet<Guid> identities)
        {
            var parent = transfer.Identity.Parent;
            var start = transfer.Identity.Start;
            var split = start != parent.Start;
            if (transfer.Step == RangeTransferStep.Retire)
            {
                if (split && (!owned.TryGetValue(parent, out var left) || left.End != start || left.Owner != parent.Owner ||
                              left.Epoch != parent.Epoch + 1 || !owned.Remove(left)))
                    throw new InvalidDataException("A combined transfer lost the retained child.");

                // The last route starting below the upper bound is the only predecessor we need to test.
                var upper = parent with { Start = checked((ulong)(parent.End - 1)) };
                if (owned.GetViewBetween(default, upper).Max.End > parent.Start)
                    throw new InvalidDataException("A retired interval was restored without a later publication.");
                RestoreParent(in parent, owned, identities);
            }
            else if (!owned.TryGetValue(parent with { Start = start }, out var successor) || successor.End != parent.End || successor.Id == parent.Id ||
                     successor.Epoch <= parent.Epoch || (split && successor.Epoch != parent.Epoch + 2) ||
                     !owned.Remove(successor))
            {
                throw new InvalidDataException("A published handoff lost its successor.");
            }
        }

        private static void RestoreParent(in RangeRoute parent, SortedSet<RangeRoute> owned, HashSet<Guid> identities)
        {
            if (!identities.Add(parent.Id) || !owned.Add(parent))
                throw new InvalidDataException("A retired parent identity was reused.");
        }
    }
}
