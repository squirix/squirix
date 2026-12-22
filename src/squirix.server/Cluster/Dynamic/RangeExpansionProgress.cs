using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Reconstructs the next expansion step from published geometry after coordinator turnover.</summary>
internal static class RangeExpansionProgress
{
    internal enum Step
    {
        Invalid,
        Split,
        Transfer,
        Done,
    }

    internal static Step Resolve(CatalogCheckpoint state, Guid target, out RangeExpansionPlan.Move move, out RangeRoute right) =>
        Replay(state, target, null, out move, out right);

    internal static void ValidateHistory(CatalogCheckpoint state, RangeExpansion expansion)
    {
        if (Replay(state, expansion.Target, expansion, out _, out _) == Step.Invalid)
            throw new InvalidDataException("Range expansion history does not match the accepted plan.");
    }

    private static Step Replay(CatalogCheckpoint state, Guid target, RangeExpansion? history,
        out RangeExpansionPlan.Move move, out RangeRoute right)
    {
        move = default;
        right = default;
        if (state.ClusterId == Guid.Empty || state.Ranges is not { Revision: > 0, Metadata.NamespaceQuota: { } quota } map ||
            map.Revision > state.Revision || quota.InitialGroups is < 1 or > 256 || map.Routes.IsDefault ||
            map.Metadata.Decisions.IsDefault || map.Metadata.Retired.IsDefault)
            return Step.Invalid;

        var founders = new RangeRoute[quota.InitialGroups];
        var identities = new HashSet<Guid>();
        for (int i = 0; i < founders.Length; i++)
        {
            var id = RangeGroupAllocation.InitialRangeId(state.ClusterId, i);
            var owner = RangeGroupAllocation.InitialGroupId(state.ClusterId, i);
            founders[i] = RangeInitialPlacement.Route(id, owner, i, founders.Length);
            _ = identities.Add(id);
        }

        if (!RangeExpansionPlan.TryCreate(founders, target, out var plan))
            return Step.Invalid;

        // Only a final publication replaces a parent. Partial batches leave the right
        // child in place until the last batch has committed the new ownership.
        var records = new List<RangeDecision>();
        ulong previousRelease = history?.Accepted ?? 0;
        bool laterPublication = false;
        foreach (var decision in map.Metadata.Decisions)
        {
            if (decision?.Change is not { } entry)
                return Step.Invalid;
            bool replaces = decision.Published != 0 && entry.Through == null;
            if (history == null)
            {
                if (replaces)
                    records.Add(decision);
                continue;
            }

            if (decision.Reservation <= history.Accepted)
            {
                if (entry.Plan == history.Plan || decision.Reservation == history.Accepted || replaces ||
                    decision.Released == 0 || decision.Released >= history.Accepted)
                    return Step.Invalid;
                continue;
            }

            // Later plans may split or move any of the completed children. Replay only
            // the interval whose exclusive reservation was granted to this operator.
            if (history.Completed != 0 && decision.Reservation > history.Completed)
            {
                if (entry.Plan == history.Plan)
                    return Step.Invalid;
                laterPublication |= replaces;
                continue;
            }

            if (entry.Plan != history.Plan || previousRelease == 0 || decision.Reservation <= previousRelease ||
                (history.Completed != 0 && (decision.Released == 0 || decision.Released > history.Completed)))
                return Step.Invalid;
            previousRelease = decision.Released;
            records.Add(decision);
        }

        if (history == null)
            records.Sort(static (a, b) => a.Published.CompareTo(b.Published));
        var retired = new HashSet<Guid>(map.Metadata.Retired);
        var expected = new List<RangeRoute>(founders);
        ulong revision = 0;
        int published = 0;
        foreach (var decision in records)
        {
            int i = published;
            if (i >= founders.Length * 2)
                return Step.Invalid;
            var change = decision.Change;
            var parent = expected[i];
            bool split = (i & 1) == 0;
            if (change.Parents.IsDefault || change.Parents.Length != 1 || change.Parents[0] != parent ||
                change.Successors.IsDefault || change.Successors.Length != (split ? 2 : 1))
                return Step.Invalid;

            foreach (var child in change.Successors)
            {
                if (child.Id == Guid.Empty || !identities.Add(child.Id))
                    return Step.Invalid;
            }

            var first = change.Successors[0];
            var next = parent with { Id = first.Id, Epoch = parent.Epoch + 1 };
            if (split)
            {
                var cut = plan[i / 2].Cut;
                var second = change.Successors[1];
                if (first != (next with { End = cut }) || second != (next with { Id = second.Id, Start = cut }))
                    return Step.Invalid;
            }
            else if (first != (next with { Owner = target }))
            {
                return Step.Invalid;
            }

            if (decision.Published == 0 || change.Through != null)
                continue;
            if (decision.Aborted || decision.Published <= revision || decision.Published > map.Revision || !retired.Remove(parent.Id))
                return Step.Invalid;
            revision = decision.Published;
            if (split)
                expected.Insert(i + 1, change.Successors[1]);
            expected[i] = first;
            published++;
        }

        bool done = published == founders.Length * 2;
        if (history != null && history.Completed != (done ? previousRelease : 0UL))
            return Step.Invalid;
        if (laterPublication)
            return Step.Done;
        if (published != map.Metadata.Retired.Length || (revision != 0 && revision != map.Revision) || expected.Count != map.Routes.Length)
            return Step.Invalid;
        for (int i = 0; i < expected.Count; i++)
        {
            if (expected[i] != map.Routes[i])
                return Step.Invalid;
        }

        if (done)
            return Step.Done;

        move = plan[published / 2];
        if ((published & 1) == 0)
            return Step.Split;

        right = expected[published];
        return Step.Transfer;
    }
}
