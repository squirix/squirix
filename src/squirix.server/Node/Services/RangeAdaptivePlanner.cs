using System;
using System.Collections.Generic;
using Squirix.Server.ClusterRuntime.Dynamic;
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

    internal Report ObservePeriodic(CatalogCheckpoint state, ulong term, RangeObservation[]? samples, Report? previous)
    {
        var report = Observe(state, term, samples ?? [], true);
        var observations = ClusterObservations.Create(samples, _clock);

        // Only management reads may reuse telemetry. Placement requires evidence from this exchange.
        return report with
        {
            OldestSample = observations?.OldestSample,
            Observations = observations ?? previous?.CurrentObservations(state.Revision, term, _clock),
        };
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
                return new Report(state.Revision, coordinatorTerm, status, null, 0, 0, rejects);

            if (forExecution && state.Ranges?.Metadata is { Policy.ObserveOnly: false, Budget: { } budget })
            {
                var veto = RangePlacementAdmission.CheckWindow(budget with { Hosts = budget.ActiveHosts(state.Membership) }, windows, _clock);
                if (veto != RangePlacementAdmission.Veto.None)
                    return Missing() with { Admission = veto };
            }

            frame.IncludeGrowth(state, _history);
            var cut = new Cut(state, frame, rejects, _clock);
            var source = state.Ranges!.Routes.AsSpan();
            var routes = new RangeRoute[source.Length];
            source.CopyTo(routes);
            Array.Sort(routes, static (a, b) => a.Start.CompareTo(b.Start));
            for (var i = 0; i < routes.Length; i++)
            {
                var route = routes[i];
                var history = _history.For(route.Id);
                if (history.Hot == 3)
                    cut.Hot(in route, history.Noise);
                if (history.Cold == RangePlacementHistory.ColdWindows && i > 0 && _history.For(routes[i - 1].Id).Cold == RangePlacementHistory.ColdWindows)
                    cut.Cold(in routes[i - 1], in route);
            }

            return new Report(state.Revision, coordinatorTerm, status, cut.Best(), cut.Examined, cut.Indivisible, rejects);
        }
        catch (OverflowException)
        {
            rejects[Rejection.Overflow] = 1;
            return Missing();
        }

        Report Missing()
        {
            return new Report(state.Revision, coordinatorTerm, _history.Reset(), null, 0, 0, rejects);
        }
    }

    internal sealed record Report(
        ulong Revision,
        ulong Term,
        RangePlacementHistory.Result Status,
        RangePlacementIntent? Choice,
        int Examined,
        int Indivisible,
        IReadOnlyDictionary<Rejection, int> Rejections)
    {
        internal RangePlacementAdmission.Veto? Admission { get; init; }

        internal long? OldestSample { get; init; }

        internal ClusterObservations? Observations { get; init; }

        internal ClusterObservations? CurrentObservations(ulong revision, ulong term, TimeProvider clock) =>
            Fresh(revision, term, clock, Observations?.OldestSample) ? Observations : null;

        internal bool IsCurrent(ulong revision, ulong term, TimeProvider clock) =>
            Fresh(revision, term, clock, OldestSample);

        private bool Fresh(ulong revision, ulong term, TimeProvider clock, long? timestamp) =>
            Revision == revision && Term == term && term != 0 && timestamp is { } oldest && RangePlacementFence.Fresh(clock, oldest);
    }

    /// <summary>Retain two finalists, not the cross product of routes, groups and hosts.</summary>
    private sealed class Cut
    {
        private readonly RangePlacementBudget _budget;
        private readonly TimeProvider _clock;
        private readonly HashSet<Guid> _evaluated = [];
        private readonly RangePlacementFrame _frame;
        private readonly RangeCatalogPolicy _policy;
        private readonly Dictionary<Rejection, int> _rejects;
        private readonly CatalogCheckpoint _state;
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
            return new RangePlacementIntent(
                Guid.Empty,
                _policy.Revision,
                _state.Ranges!.Revision,
                option.Action,
                option.Group,
                option.Range,
                option.Target,
                option.Boundary,
                winner.Neighbor,
                winner.Source,
                score.Before,
                score.Peak,
                score.Settled,
                score.Milliseconds,
                option.Cost.ReplicatedBytes,
                RangePlacementHistory.HorizonSeconds,
                option.Action == RangePlacementKind.Leader ? _frame.LeaderTerm(option.Group) : 0);
        }

        internal void Cold(in RangeRoute left, in RangeRoute right)
        {
            if (left.End != right.Start || !Ready(left.Owner) || !Ready(right.Owner))
                return;
            if (left.Owner == right.Owner)
            {
                var hosts = _frame.Project((string.Empty, string.Empty), default, [], [], (0, 0), out var cost);
                Consider(
                    new Candidate(RangePlacementKind.Merge, left.Owner, left.Id, left.Owner.ToString("N"), 0, hosts, cost, RangeCatalogCodec.Width, true),
                    200,
                    string.Empty,
                    right.Id);
                return;
            }

            Colocate(in left, in right);
            Colocate(in right, in left);
        }

        internal void Hot(in RangeRoute route, int noise)
        {
            var id = route.Owner;
            if (!Ready(id) || _frame.Demand(id, route.Id) is not { } row || _frame.Leader(id) is not { } leader)
                return;
            var from = _state.Groups!.FindPlacement(id)!.EffectiveVoters;
            if (_evaluated.Add(id))
            {
                foreach (var voter in from)
                {
                    if (string.Equals(voter, leader, StringComparison.Ordinal) || !_frame.CanLead(voter, id))
                        continue;
                    var hosts = _frame.Project((leader, voter), _frame.LeaderShift(leader, voter, id), [], [], (0, 0), out var cost);
                    Consider(new Candidate(RangePlacementKind.Leader, id, Guid.Empty, voter, 0, hosts, cost, 0, true), noise, leader);
                }

                Replicas(id, leader, from.AsSpan(), noise);
            }

            Transfers(in route, row, leader, noise);
        }

        private static RangePlacementResources RightChild(in RangePlacementResources whole, RangeDemand row, ulong boundary)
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
            return whole with
            {
                Cpu = RangePlacementMath.Scale(whole.Cpu, cpu, row.Completed),
                Network = row.ClientBytes == 0 ? 0 : RangePlacementMath.Scale(whole.Network, network, row.ClientBytes),
            };
        }

        private bool Allows(Guid source, Guid target)
        {
            if (!_transfers.TryGetValue((source, target), out var pass))
            {
                pass = _budget.AllowsTransfer(_state, source, target);
                _transfers.Add((source, target), pass);
            }

            return pass;
        }

        private void Colocate(in RangeRoute route, in RangeRoute neighbor)
        {
            if (Allows(route.Owner, neighbor.Owner) && _frame.Leader(route.Owner) is { } source && _frame.TrySize(source, route.Owner, route.Id, _clock, out var size))
                Transfer(in route, neighbor.Owner, size, default, 0, 200, neighbor.Id);
        }

        private void Consider(Candidate option, int noise, string source, Guid neighbor = default)
        {
            Examined++;
            if (!_policy.ObserveOnly && !_policy.Execution.Allows(option.Action))
                option = option with { Eligible = false };
            var reason = Evaluate(in _policy, in option, noise, out var score);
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
            return;

            bool Better(Finalist? current)
            {
                if (current == null)
                    return true;
                var order = Compare(in option, in score, current.Option, current.Score);
                return order < 0 || (order == 0 && string.CompareOrdinal(source, current.Source) < 0);
            }
        }

        private bool Ready(Guid group) => RangeDecisionLedger.Configuration(_state, group) > 0 && !RangeDecisionLedger.Uses(_state, group) &&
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
                if (string.Equals(leader, voter, StringComparison.Ordinal))
                    continue;

                foreach (var host in _budget.Hosts)
                {
                    if (!host.Eligible || voters.Contains(host.NodeId) || !_budget.AllowsLearner(_state, new CatalogLearnerPlan(Guid.AllBitsSet, group, host.NodeId, voter)))
                        continue;
                    var shift = _frame.Replication(voter, group);
                    var hosts = _frame.ProjectReplica((voter, host.NodeId), in shift, voters, bytes, _frame.Mutations(leader, group, null), group, out var cost);
                    Consider(new Candidate(RangePlacementKind.Replica, group, Guid.Empty, host.NodeId, 0, hosts, cost, 0, true), noise, voter);
                }
            }
        }

        private void Transfer(in RangeRoute route, Guid target, long size, in RangePlacementResources shift, ulong boundary, int noise, Guid neighbor)
        {
            var group = route.Owner;
            var source = _frame.Leader(group)!;
            var directory = _state.Groups!;
            var hosts = _frame.Project(
                (source, _frame.Leader(target)!),
                in shift,
                directory.FindPlacement(group)!.EffectiveVoters.AsSpan(),
                directory.FindPlacement(target)!.EffectiveVoters.AsSpan(),
                (size, _frame.Mutations(source, group, route.Id)),
                out var cost,
                group);
            var kind = boundary == 0 ? RangePlacementKind.Transfer : RangePlacementKind.SplitAndMove;
            if (neighbor != Guid.Empty)
                kind = RangePlacementKind.Colocate;
            Consider(
                new Candidate(kind, group, route.Id, target.ToString("N"), boundary, hosts, cost, neighbor == Guid.Empty ? 0 : RangeCatalogCodec.Width, true),
                noise,
                source,
                neighbor);
        }

        private void Transfers(in RangeRoute route, RangeDemand row, string leader, int noise)
        {
            var id = route.Owner;
            var bytes = _frame.PreferBytes(leader);
            var boundaries = RangePlacementBoundaries.Select(in route, row, bytes, stackalloc ulong[RangePlacementBoundaries.MaximumCuts]);
            if (boundaries.Length == 0)
                Indivisible++;
            if (!_frame.TrySize(leader, id, route.Id, _clock, out var size))
                return;
            var whole = _frame.Leadership(leader, id, route.Id);
            foreach (var placement in _state.Groups!.Placements)
            {
                var target = placement.Plan.GroupId;
                if (target == id || !Ready(target) || _frame.Leader(target) is not { } recipient || string.Equals(leader, recipient, StringComparison.Ordinal) ||
                    !Allows(id, target))
                    continue;

                Transfer(in route, target, size, in whole, 0, noise, Guid.Empty);
                foreach (var boundary in boundaries)
                {
                    var child = RightChild(in whole, row, boundary);
                    Transfer(in route, target, size, in child, boundary, noise, Guid.Empty);
                }
            }
        }

        private sealed record Finalist(Candidate Option, Score Score, int Noise, string Source, Guid Neighbor);
    }
}
