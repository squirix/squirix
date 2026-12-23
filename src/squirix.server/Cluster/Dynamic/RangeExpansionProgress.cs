using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>Reconstructs the next expansion step from published geometry after coordinator turnover.</summary>
internal static class RangeExpansionProgress
{
    internal enum Step
    {
        /// <summary>The input does not satisfy the required invariants.</summary>
        Invalid = 0,

        /// <summary>Divide the parent range.</summary>
        Split = 1,

        /// <summary>Move the interval to another group.</summary>
        Transfer = 2,

        /// <summary>No further work remains.</summary>
        Done = 3,
    }

    internal static Step Resolve(CatalogCheckpoint state, Guid target, out RangeExpansionPlan.Move move, out RangeRoute right) =>
        Replay(state, target, null, out move, out right);

    internal static void ValidateHistory(CatalogCheckpoint state, RangeExpansion expansion)
    {
        if (Replay(state, expansion.Target, expansion, out _, out _) == Step.Invalid)
            throw new InvalidDataException("Range expansion history does not match the accepted plan.");
    }

    private static Step Replay(
        CatalogCheckpoint state,
        Guid target,
        RangeExpansion? history,
        out RangeExpansionPlan.Move move,
        out RangeRoute right)
    {
        move = default;
        right = default;
        if (state.ClusterId == Guid.Empty || state.Ranges is not { Revision: > 0, Metadata.NamespaceQuota: { } quota } map ||
            map.Revision > state.Revision || quota.InitialGroups is < 1 or > 256 || map.Routes.IsDefault ||
            map.Metadata.Decisions.IsDefault || map.Metadata.Retired.IsDefault)
            return Step.Invalid;

        var founders = new RangeRoute[quota.InitialGroups];
        var identities = new HashSet<Guid>();
        InitializeFounders(state, founders, identities);

        if (!RangeExpansionPlan.TryCreate(founders, target, out var plan))
            return Step.Invalid;

        var records = new List<RangeDecision>();
        if (!Collect(map.Metadata, history, records, out var previousRelease, out var laterPublication))
            return Step.Invalid;

        if (history == null)
            records.Sort(static (a, b) => a.Published.CompareTo(b.Published));
        var expected = new List<RangeRoute>(founders);
        if (!ReplayRecords(map, plan.AsSpan(), records, identities, expected, out var revision, out var published))
            return Step.Invalid;

        var done = published == founders.Length * 2;
        if (history != null && history.Completed != (done ? previousRelease : 0UL))
            return Step.Invalid;
        if (laterPublication)
            return Step.Done;
        if (!MatchesPublished(map, expected, revision, published))
            return Step.Invalid;

        if (done)
            return Step.Done;

        move = plan[published / 2];
        if ((published & 1) == 0)
            return Step.Split;

        right = expected[published];
        return Step.Transfer;
    }

    private static void InitializeFounders(CatalogCheckpoint state, RangeRoute[] founders, HashSet<Guid> identities)
    {
        for (var i = 0; i < founders.Length; i++)
        {
            var id = RangeGroupAllocation.InitialRangeId(state.ClusterId, i);
            var owner = RangeGroupAllocation.InitialGroupId(state.ClusterId, i);
            founders[i] = RangeInitialPlacement.Route(id, owner, i, founders.Length);
            _ = identities.Add(id);
        }
    }

    private static bool MatchesPublished(RangeCatalogState map, List<RangeRoute> expected, ulong revision, int published)
    {
        if (published != map.Metadata.Retired.Length || (revision != 0 && revision != map.Revision) || expected.Count != map.Routes.Length)
            return false;
        for (var i = 0; i < expected.Count; i++)
        {
            if (expected[i] != map.Routes[i])
                return false;
        }

        return true;
    }

    private static bool Collect(
        RangeCatalogMetadata metadata,
        RangeExpansion? history,
        List<RangeDecision> records,
        out ulong previousRelease,
        out bool laterPublication)
    {
        // Only a final publication replaces a parent. Partial batches leave the right
        // child in place until the last batch has committed the new ownership.
        previousRelease = history?.Accepted ?? 0;
        laterPublication = false;
        foreach (var decision in metadata.Decisions)
        {
            if (decision?.Change is not { } entry)
                return false;
            var replaces = decision.Published != 0 && entry.Through == null;
            if (history == null)
            {
                if (replaces)
                    records.Add(decision);
                continue;
            }

            if (!CollectInterval(decision, history, records, replaces, ref previousRelease, ref laterPublication))
                return false;
        }

        return true;
    }

    private static bool CollectInterval(
        RangeDecision decision,
        RangeExpansion history,
        List<RangeDecision> records,
        bool replaces,
        ref ulong previousRelease,
        ref bool laterPublication)
    {
        var entry = decision.Change;
        if (decision.Reservation <= history.Accepted)
        {
            return entry.Plan != history.Plan && decision.Reservation != history.Accepted && !replaces &&
                decision.Released != 0 && decision.Released < history.Accepted;
        }

        // Later plans may split or move any of the completed children. Replay only
        // the interval whose exclusive reservation was granted to this operator.
        if (history.Completed != 0 && decision.Reservation > history.Completed)
        {
            if (entry.Plan == history.Plan)
                return false;
            laterPublication |= replaces;
            return true;
        }

        if (entry.Plan != history.Plan || previousRelease == 0 || decision.Reservation <= previousRelease ||
            (history.Completed != 0 && (decision.Released == 0 || decision.Released > history.Completed)))
            return false;
        previousRelease = decision.Released;
        records.Add(decision);
        return true;
    }

    private static bool ReplayRecords(
        RangeCatalogState map,
        ReadOnlySpan<RangeExpansionPlan.Move> plan,
        List<RangeDecision> records,
        HashSet<Guid> identities,
        List<RangeRoute> expected,
        out ulong revision,
        out int published)
    {
        var retired = new HashSet<Guid>(map.Metadata.Retired);
        revision = 0;
        published = 0;
        foreach (var decision in CollectionsMarshal.AsSpan(records))
        {
            var i = published;
            if (i >= plan.Length * 2)
                return false;
            var change = decision.Change;
            var parent = expected[i];
            var split = (i & 1) == 0;
            if (!Matches(decision, in parent, split, plan[i / 2].Cut, plan[i / 2].Target, identities))
                return false;

            if (decision.Published == 0 || change.Through != null)
                continue;
            if (decision.Aborted || decision.Published <= revision || decision.Published > map.Revision || !retired.Remove(parent.Id))
                return false;
            revision = decision.Published;
            if (split)
                expected.Insert(i + 1, change.Successors[1]);
            expected[i] = change.Successors[0];
            published++;
        }

        return true;
    }

    private static bool Matches(RangeDecision decision, in RangeRoute parent, bool split, ulong cut, Guid target, HashSet<Guid> identities)
    {
        var change = decision.Change;
        if (change.Parents.IsDefault || change.Parents.Length != 1 || change.Parents[0] != parent ||
            change.Successors.IsDefault || change.Successors.Length != (split ? 2 : 1))
            return false;

        foreach (var child in change.Successors)
        {
            if (child.Id == Guid.Empty || !identities.Add(child.Id))
                return false;
        }

        var first = change.Successors[0];
        var next = parent with { Id = first.Id, Epoch = parent.Epoch + 1 };
        if (split)
        {
            var second = change.Successors[1];
            if (first != next with { End = cut } || second != next with { Id = second.Id, Start = cut })
                return false;
        }
        else if (first != next with { Owner = target })
        {
            return false;
        }

        return true;
    }
}
