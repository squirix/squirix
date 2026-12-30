using System;
using System.Collections.Generic;
using System.IO;
using System.Runtime.InteropServices;
using Squirix.Transport.Wire;

namespace Squirix.Server.ClusterRuntime.Dynamic;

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

        /// <summary>All remaining sources are reserved or awaiting cleanup.</summary>
        Waiting = 4,
    }

    internal static Step Resolve(CatalogCheckpoint state, Guid target, out RangeExpansionPlan.Move move, out RangeRoute right) => Replay(state, target, null, out move, out right);

    internal static void ValidateHistory(CatalogCheckpoint state, RangeExpansion expansion)
    {
        if (Replay(state, expansion.Target, expansion, out _, out _) == Step.Invalid)
            throw new InvalidDataException("Range expansion history does not match the accepted plan.");
    }

    private static bool Collect(RangeCatalogMetadata metadata, RangeExpansion? history, List<RangeDecision> records, out ulong previousRelease, out bool laterPublication)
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
            return entry.Plan != history.Plan && decision.Reservation != history.Accepted && !replaces && decision.Released != 0 && decision.Released < history.Accepted;

        // Later plans may split or move any of the completed children. Replay only
        // the interval whose exclusive reservation was granted to this operator.
        if (history.Completed != 0 && decision.Reservation > history.Completed)
        {
            if (entry.Plan == history.Plan)
                return false;
            laterPublication |= replaces;
            return true;
        }

        if (entry.Plan != history.Plan || (records.Count != 0 && decision.Reservation <= records[^1].Reservation) ||
            (history.Completed != 0 && (decision.Released == 0 || decision.Released > history.Completed)))
            return false;
        previousRelease = Math.Max(previousRelease, decision.Released);
        records.Add(decision);
        return true;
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

    private static Step Replay(CatalogCheckpoint state, Guid target, RangeExpansion? history, out RangeExpansionPlan.Move move, out RangeRoute right)
    {
        move = default;
        right = default;
        if (state.ClusterId == Guid.Empty || state.Ranges is not { Revision: > 0, Metadata.NamespaceQuota: { } quota } map || map.Revision > state.Revision ||
            quota.InitialGroups is < 1 or > 256 || map.Routes.IsDefault || map.Metadata.Decisions.IsDefault || map.Metadata.Retired.IsDefault)
            return Step.Invalid;

        var founders = new RangeRoute[quota.InitialGroups];
        var identities = new HashSet<Guid>();
        InitializeFounders(state, founders, identities);

        if (!RangeExpansionPlan.TryCreate(founders, target, out var plan))
            return Step.Invalid;

        var records = new List<RangeDecision>();
        if (!Collect(map.Metadata, history ?? map.Metadata.Expansion, records, out var previousRelease, out var laterPublication))
            return Step.Invalid;

        var progress = new Progress(founders, target);
        return progress.ReplayRecords(map, plan.AsSpan(), records, identities)
            ? progress.NextStep(map, plan.AsSpan(), (history, previousRelease, laterPublication), out move, out right)
            : Step.Invalid;
    }

    /// <summary>Reservations are ordered. Different sources can publish and release in either order.</summary>
    private sealed class Progress
    {
        private readonly RangeDecision?[] _last;
        private readonly RangeRoute[] _left;
        private readonly Guid _target;
        private int _retired;
        private ulong _revision;

        internal Progress(RangeRoute[] founders, Guid target)
        {
            Current = founders;
            _target = target;
            _left = new RangeRoute[founders.Length];
            _last = new RangeDecision?[founders.Length];
        }

        private RangeRoute[] Current { get; }

        private bool Pending { get; set; }

        internal bool ReplayRecords(RangeCatalogState map, ReadOnlySpan<RangeExpansionPlan.Move> plan, List<RangeDecision> records, HashSet<Guid> identities)
        {
            var retired = new HashSet<Guid>(map.Metadata.Retired);
            var publications = new HashSet<ulong>();
            foreach (var decision in CollectionsMarshal.AsSpan(records))
            {
                var i = Next(decision.Reservation);
                if (i >= plan.Length || !Compatible(decision) || !Matches(decision, in Current[i], _left[i] == default, plan[i].Cut, _target, identities))
                    return false;

                // Without an active plan only the published geometry is being reconstructed.
                if (map.Metadata.Expansion != null)
                {
                    _last[i] = decision;
                    Pending |= decision.Released == 0;
                }

                var change = decision.Change;
                if (decision.Published == 0 || change.Through != null)
                    continue;
                if (decision.Aborted || decision.Published > map.Revision || !publications.Add(decision.Published) || !retired.Remove(Current[i].Id))
                    return false;
                _revision = Math.Max(_revision, decision.Published);
                if (change.Successors.Length == 2)
                    _left[i] = change.Successors[0];
                Current[i] = change.Destination;
                _retired++;
            }

            return true;
        }

        internal Step NextStep(
            RangeCatalogState map,
            ReadOnlySpan<RangeExpansionPlan.Move> plan,
            (RangeExpansion? Expansion, ulong Released, bool Later) history,
            out RangeExpansionPlan.Move move,
            out RangeRoute right)
        {
            move = default;
            right = default;
            var i = Next(ulong.MaxValue);
            var done = i == Current.Length && !Pending;
            if (history.Expansion != null && history.Expansion.Completed != (done ? history.Released : 0UL))
                return Step.Invalid;
            if (history.Later)
                return done ? Step.Done : Step.Invalid;
            if (!MatchesMap(map))
                return Step.Invalid;
            if (i == Current.Length)
                return done ? Step.Done : Step.Waiting;

            move = plan[i];
            if (Current[i] == move.Parent)
                return Step.Split;
            right = Current[i];
            return Step.Transfer;
        }

        private static bool Active(RangeDecision? last, ulong reservation) => last != null && (last.Released == 0 || last.Released >= reservation);

        private static bool Matches(RangeDecision decision, in RangeRoute parent, bool split, ulong cut, Guid target, HashSet<Guid> identities)
        {
            var change = decision.Change;
            if (change.Parents.IsDefault || change.Parents.Length != 1 || change.Parents[0] != parent || change.Successors.IsDefault || change.Successors.Length != (split ? 2 : 1))
                return false;

            foreach (var child in change.Successors)
            {
                if (child.Id == Guid.Empty || !identities.Add(child.Id))
                    return false;
            }

            var first = change.Successors[0];
            var next = parent with { Id = first.Id, Epoch = parent.Epoch + 1 };
            if (!split)
                return first == next with { Owner = target };

            var second = change.Successors[1];
            var right = next with { Id = second.Id, Start = cut };
            if (change.IsSplitTransfer)
                right = right with { Owner = target, Epoch = parent.Epoch + 2 };
            return change.After == null && change.Through == null && first == next with { End = cut } && second == right;
        }

        private static bool MatchesPublished(RangeCatalogState map, List<RangeRoute> expected, ulong revision, int retired)
        {
            if (retired != map.Metadata.Retired.Length || (revision != 0 && revision != map.Revision) || expected.Count != map.Routes.Length)
                return false;
            for (var i = 0; i < expected.Count; i++)
            {
                if (expected[i] != map.Routes[i])
                    return false;
            }

            return true;
        }

        private bool Compatible(RangeDecision decision)
        {
            var active = 0;
            foreach (var prior in _last)
            {
                if (prior == null || !Active(prior, decision.Reservation))
                    continue;

                if (prior.Released == decision.Reservation || !prior.Change.IsSplitTransfer || !decision.Change.IsSplitTransfer || ++active >= RangeExpansion.TargetLimit)
                    return false;
            }

            return true;
        }

        private bool MatchesMap(RangeCatalogState map)
        {
            var expected = new List<RangeRoute>(map.Routes.Length);
            for (var i = 0; i < Current.Length; i++)
            {
                if (_left[i] != default)
                    expected.Add(_left[i]);
                expected.Add(Current[i]);
            }

            return MatchesPublished(map, expected, _revision, _retired);
        }

        private int Next(ulong reservation)
        {
            for (var i = 0; i < Current.Length; i++)
            {
                if (Current[i].Owner != _target && !Active(_last[i], reservation))
                    return i;
            }

            return Current.Length;
        }
    }
}
