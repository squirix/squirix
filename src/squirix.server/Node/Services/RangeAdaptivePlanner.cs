using System;
using System.Collections.Generic;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Transport.Wire;
using static Squirix.Server.Node.Services.RangePlacementScoring;

namespace Squirix.Server.Node.Services;

/// <summary>Produces a recommendation, never a command. Only a later authorized reservation assigns an attempt ID.</summary>
internal sealed class RangeAdaptivePlanner
{
    private readonly TimeProvider _clock;
    private readonly RangePlacementHistory _history = new();

    internal RangeAdaptivePlanner(TimeProvider clock)
    {
        _clock = clock;
    }

    internal sealed record Report(ulong Revision, ulong Term, RangePlacementHistory.Result Status,
        RangePlacementIntent? Choice, int Examined, int Indivisible, IReadOnlyDictionary<Rejection, int> Rejections)
    {
        internal RangePlacementAdmission.Veto? Admission { get; init; }

        internal long? OldestSample { get; init; }
    }

    internal Report Observe(CatalogCheckpoint state, ulong coordinatorTerm, RangeObservation[] windows, bool forExecution = false)
    {
        var frame = new RangePlacementFrame();
        var rejects = new Dictionary<Rejection, int>();
        try
        {
            if (!RangeObservationSet.Valid(state, windows, _clock) || !frame.TryLoad(state, windows))
                return Missing();

            var status = _history.Advance(state, coordinatorTerm, windows, frame.Pressure, _clock);
            if (status != RangePlacementHistory.Result.Accepted)
                return new(state.Revision, coordinatorTerm, status, null, 0, 0, rejects);

            if (forExecution && state.Ranges?.Metadata is { Policy.ObserveOnly: false, Budget: { } budget })
            {
                var veto = RangePlacementAdmission.CheckWindow(budget, windows, _clock);
                if (veto != RangePlacementAdmission.Veto.None)
                    return Missing() with { Admission = veto };
            }

            frame.IncludeGrowth(state, _history);
            var cut = new Cut(state, frame, rejects, _clock);
            var routes = state.Ranges!.Routes.AsSpan().ToArray();
            Array.Sort(routes, static (a, b) => a.Start.CompareTo(b.Start));
            for (int i = 0; i < routes.Length; i++)
            {
                var route = routes[i];
                var history = _history.For(route.Id);
                if (history.Hot == 3)
                    cut.Hot(route, history.Noise);
                if (history.Cold == 12 && i > 0 && _history.For(routes[i - 1].Id).Cold == 12)
                    cut.Cold(routes[i - 1], route);
            }

            return new(state.Revision, coordinatorTerm, status, cut.Best(), cut.Examined, cut.Indivisible, rejects);
        }
        catch (OverflowException)
        {
            rejects[Rejection.Overflow] = 1;
            return Missing();
        }

        Report Missing() => new(state.Revision, coordinatorTerm, _history.Reset(), null, 0, 0, rejects);
    }

    // Retain two finalists, not the cross product of routes, groups and hosts.
    private sealed class Cut
    {
        private readonly CatalogCheckpoint _state;
        private readonly RangePlacementFrame _frame;
        private readonly Dictionary<Rejection, int> _rejects;
        private readonly TimeProvider _clock;
        private readonly RangePlacementBudget _budget;
        private readonly RangeCatalogPolicy _policy;
        private readonly HashSet<Guid> _evaluated = [];
        private readonly Dictionary<(Guid Source, Guid Target), bool> _transfers = [];
        private Finalist? _best;
        private Finalist? _lead;

        internal Cut(CatalogCheckpoint state, RangePlacementFrame frame, Dictionary<Rejection, int> rejects, TimeProvider clock)
        {
            _state = state;
            _frame = frame;
            _rejects = rejects;
            _clock = clock;
            _budget = state.Ranges!.Metadata.Budget!;
            _policy = state.Ranges.Metadata.Policy;
        }

        internal int Examined { get; private set; }

        internal int Indivisible { get; private set; }

        internal RangePlacementIntent? Best()
        {
            var winner = _best;
            if (winner == null)
                return null;
            if (_lead != null && _lead.Score.Settled - winner.Score.Settled <= Math.Max(_lead.Noise, winner.Noise) &&
                (winner.Score.Milliseconds > 0 || winner.Option.Cost.ReplicatedBytes > 0))
                winner = _lead;
            var option = winner.Option;
            var score = winner.Score;
            return new RangePlacementIntent(Guid.Empty, _policy.Revision, _state.Ranges!.Revision, option.Action,
                option.Group, option.Range, option.Target, option.Boundary, winner.Neighbor, winner.Source,
                score.Before, score.Peak, score.Settled, score.Milliseconds, option.Cost.ReplicatedBytes,
                RangePlacementHistory.HorizonSeconds, option.Action == RangePlacementKind.Leader ? _frame.LeaderTerm(option.Group) : 0);
        }

        internal void Hot(RangeRoute route, int noise)
        {
            Guid id = route.Owner;
            if (!Ready(id) || _frame.Demand(id, route.Id) is not { } row || _frame.Leader(id) is not { } leader)
                return;
            var from = _state.Groups!.FindPlacement(id)!.EffectiveVoters;
            if (_evaluated.Add(id))
            {
                foreach (string voter in from)
                {
                    if (voter == leader || !_frame.CanLead(voter, id))
                        continue;
                    var hosts = _frame.Project(leader, voter, _frame.LeaderShift(leader, voter, id), [], [], 0, 0, out var cost);
                    Consider(new(RangePlacementKind.Leader, id, Guid.Empty, voter, 0, hosts, cost, 0, true), noise, leader);
                }

                Replicas(id, leader, from.AsSpan(), noise);
            }

            bool bytes = _frame.PreferBytes(leader);
            var boundaries = RangePlacementBoundaries.Select(route, row, bytes);
            if (boundaries.Length == 0)
                Indivisible++;
            if (!_frame.TrySize(leader, id, route.Id, _clock, out var size))
                return;
            var whole = _frame.Leadership(leader, id, route.Id);
            foreach (var placement in _state.Groups.Placements)
            {
                var target = placement.Plan.GroupId;
                if (target == id || !Ready(target) || _frame.Leader(target) is not { } recipient || leader == recipient ||
                    !Allows(id, target))
                    continue;

                Transfer(route, target, size, whole, 0, noise, Guid.Empty);
                foreach (ulong boundary in boundaries)
                {
                    long cpu = 0;
                    long network = 0;
                    foreach (var bin in row.Bins)
                    {
                        if (bin.Hash >= boundary)
                        {
                            cpu = checked(cpu + bin.Reads + bin.Writes);
                            network = checked(network + bin.Bytes);
                        }
                    }

                    // Move the right child. Bound its physical cost by the entire parent's size.
                    var child = whole with
                    {
                        Cpu = RangePlacementFrame.Scale(whole.Cpu, cpu, row.Completed),
                        Network = row.ClientBytes == 0 ? 0 : RangePlacementFrame.Scale(whole.Network, network, row.ClientBytes),
                    };
                    Transfer(route, target, size, child, boundary, noise, Guid.Empty);
                }
            }
        }

        internal void Cold(RangeRoute left, RangeRoute right)
        {
            if (left.End != right.Start || !Ready(left.Owner) || !Ready(right.Owner))
                return;
            if (left.Owner == right.Owner)
            {
                var hosts = _frame.Project(string.Empty, string.Empty, default, [], [], 0, 0, out var cost);
                Consider(new(RangePlacementKind.Merge, left.Owner, left.Id, left.Owner.ToString("N"), 0,
                    hosts, cost, RangeCatalogCodec.Width, true), 200, string.Empty, right.Id);
                return;
            }

            Colocate(left, right);
            Colocate(right, left);
        }

        private void Colocate(RangeRoute route, RangeRoute neighbor)
        {
            if (Allows(route.Owner, neighbor.Owner) && _frame.Leader(route.Owner) is { } source &&
                _frame.TrySize(source, route.Owner, route.Id, _clock, out long size))
                Transfer(route, neighbor.Owner, size, default, 0, 200, neighbor.Id);
        }

        private bool Allows(Guid source, Guid target)
        {
            if (!_transfers.TryGetValue((source, target), out bool pass))
            {
                pass = _budget.AllowsTransfer(_state, source, target);
                _transfers.Add((source, target), pass);
            }

            return pass;
        }

        private bool Ready(Guid group) =>
            RangeDecisionLedger.Configuration(_state, group) > 0 && !RangeDecisionLedger.Uses(_state, group) &&
            !RangeGroupLifecycle.IsDraining(_state, group) && !RangeGroupLifecycle.IsRetired(_state, group);

        private void Replicas(Guid group, string leader, ReadOnlySpan<string> voters, int noise)
        {
            if (voters.Length == _budget.Hosts.Length)
                return;
            long bytes = 0;
            foreach (var voter in voters)
            {
                if (!_frame.TrySize(voter, group, null, _clock, out var physical))
                    return;
                bytes = Math.Max(bytes, physical);
            }

            foreach (var voter in voters)
            {
                if (leader == voter)
                    continue;

                foreach (var host in _budget.Hosts)
                {
                    if (!host.Eligible || voters.Contains(host.NodeId) ||
                        !_budget.AllowsLearner(_state, new CatalogLearnerPlan(Guid.AllBitsSet, group, host.NodeId, voter)))
                        continue;
                    var shift = _frame.Replication(voter, group);
                    var hosts = _frame.ProjectReplica(voter, host.NodeId, shift, voters,
                        bytes, _frame.Mutations(leader, group, null), group, out var cost);
                    Consider(new(RangePlacementKind.Replica, group, Guid.Empty, host.NodeId, 0,
                        hosts, cost, 0, true), noise, voter);
                }
            }
        }

        private void Transfer(RangeRoute route, Guid target, long size, RangePlacementResources shift,
            ulong boundary, int noise, Guid neighbor)
        {
            Guid group = route.Owner;
            var source = _frame.Leader(group)!;
            var directory = _state.Groups!;
            var hosts = _frame.Project(source, _frame.Leader(target)!, shift,
                directory.FindPlacement(group)!.EffectiveVoters.AsSpan(),
                directory.FindPlacement(target)!.EffectiveVoters.AsSpan(),
                size, _frame.Mutations(source, group, route.Id), out var cost, group);
            var kind = neighbor != Guid.Empty ? RangePlacementKind.Colocate :
                boundary == 0 ? RangePlacementKind.Transfer : RangePlacementKind.SplitAndMove;
            Consider(new(kind, group, route.Id, target.ToString("N"), boundary, hosts, cost,
                neighbor == Guid.Empty ? 0 : RangeCatalogCodec.Width, true), noise, source, neighbor);
        }

        private void Consider(Candidate option, int noise, string source, Guid neighbor = default)
        {
            Examined++;
            if (!_policy.ObserveOnly && !_policy.Execution.Allows(option.Action))
                option = option with { Eligible = false };
            var reason = Evaluate(_policy, option, noise, out var score);
            if (reason != Rejection.None)
            {
                _rejects[reason] = _rejects.GetValueOrDefault(reason) + 1;
                return;
            }

            var finalist = new Finalist(option, score, noise, source, neighbor);
            if (Better(_best))
                _best = finalist;
            if (option.Action == RangePlacementKind.Leader && Better(_lead))
                _lead = finalist;

            bool Better(Finalist? current)
            {
                if (current == null)
                    return true;
                int order = Compare(option, score, current.Option, current.Score);
                return order < 0 || (order == 0 && string.CompareOrdinal(source, current.Source) < 0);
            }
        }

        private sealed record Finalist(Candidate Option, Score Score, int Noise, string Source, Guid Neighbor);
    }
}
