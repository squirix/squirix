using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Threading;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>The leader table of a node with replicated groups, read from the election state of each served group.</summary>
/// <remarks>
/// The election state is the only source of authority and of the known leader: the table keeps no copy that could lag behind a step-down,
/// so authority disappears from it at the moment the state revokes it. The table only remembers, per served group, the refuted route of
/// the highest term, and hides every known leader of that term or below until the state reports a leader of a higher term; and, per group
/// it does not serve, the leader of the highest term a member named. That memory is process-local, bounded by the groups of the ring, and
/// never durable. A follower names its leader only while it heard from it within one election timeout, so a leader gone silent is no
/// route and waiters are woken when a contact revives it.
/// </remarks>
[ThreadSafe]
internal sealed class ReplicaLeaderTable : IGroupLeaderTable
{
    private readonly ConcurrentDictionary<string, LeaderRoute> _learned = new(StringComparer.Ordinal);
    private readonly ConcurrentDictionary<string, LeaderRoute> _refuted = new(StringComparer.Ordinal);
    private readonly ReplicaGroupRegistry _registry;
    private readonly IReplicaGroupLocator _replicaGroups;
    private readonly string _selfId;

    /// <summary>Initializes a new instance of the <see cref="ReplicaLeaderTable" /> class.</summary>
    /// <param name="registry">The registry holding the election state of every served group.</param>
    /// <param name="selfId">The identifier of this node, the leader of the groups it has authority in.</param>
    /// <param name="replicaGroups">Resolves the replica set of a group; a learned leader must belong to it.</param>
    /// <exception cref="ArgumentOutOfRangeException">The election options of the registry hold an unbounded wait for a leader.</exception>
    internal ReplicaLeaderTable(ReplicaGroupRegistry registry, string selfId, IReplicaGroupLocator replicaGroups)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentException.ThrowIfNullOrWhiteSpace(selfId);
        ArgumentNullException.ThrowIfNull(replicaGroups);
        ElectionTimerOptions.EnsureValidLeaderWait(registry.Election);
        _registry = registry;
        _selfId = selfId;
        _replicaGroups = replicaGroups;
    }

    /// <inheritdoc />
    public bool HasLocalAuthority(string groupId, out ulong term)
    {
        term = 0;
        if (!_registry.TryGetState(groupId, out var state))
            return false;

        var view = state.ReadRoute();
        if (view.HasAuthority)
            term = view.Term;

        return view.HasAuthority;
    }

    /// <inheritdoc />
    /// <remarks>
    /// The replica set decides whether this node serves the group, so a hint is ignored for a served group before the registry opens too. A
    /// member learned in term zero, because it served a fallback, gives way to any hint of a higher term, even one that is already stale; such a
    /// hint answers stale in its turn and is then forgotten.
    /// </remarks>
    void IGroupLeaderTable.Learn(string groupId, in LeaderRoute hint)
    {
        if (string.IsNullOrEmpty(hint.NodeId) || string.Equals(hint.NodeId, _selfId, StringComparison.Ordinal))
            return;

        var members = _replicaGroups.GetReplicaMembers(groupId);
        if (Array.IndexOf(members, _selfId) >= 0 || Array.IndexOf(members, hint.NodeId) < 0)
            return;

        // The hint of the higher term is kept, so a late hint of an older leader cannot replace a newer one.
        _ = _learned.AddOrUpdate(groupId, static (_, added) => added, static (_, kept, added) => added.Term >= kept.Term ? added : kept, hint);
    }

    /// <inheritdoc />
    public GroupLeaderView Read(string groupId)
    {
        if (!_registry.TryGetState(groupId, out var state) || (_registry.IsLearner(groupId) && !state.IsElectionDriven))
            return default;

        var view = state.ReadRoute();
        if (view.HasAuthority)
            return view with { Known = new LeaderRoute(_selfId, view.Term) };

        if (!view.HasLeader || !_refuted.TryGetValue(groupId, out var refuted))
            return view;

        if (view.Known.Term <= refuted.Term)
            return view with { Known = default };

        // The state reports a leader of a higher term: the refutation is spent. Only the refutation read here is removed, never a newer one.
        _ = _refuted.TryRemove(new KeyValuePair<string, LeaderRoute>(groupId, refuted));
        return view;
    }

    /// <inheritdoc />
    void IGroupLeaderTable.Refute(string groupId, in LeaderRoute route)
    {
        if (string.IsNullOrEmpty(route.NodeId))
            return;

        if (!_registry.TryGetState(groupId, out var state) || (_registry.IsLearner(groupId) && !state.IsElectionDriven))
        {
            Forget(groupId, in route);
            return;
        }

        // The refutation of the higher term is kept, so a late refutation of an older route cannot bring back a newer stale one.
        _ = _refuted.AddOrUpdate(groupId, static (_, added) => added, static (_, kept, added) => added.Term >= kept.Term ? added : kept, route);
    }

    /// <inheritdoc />
    public bool TryGetLeader(string groupId, out LeaderRoute route)
    {
        var view = Read(groupId);
        route = view.Known;
        return view.HasLeader;
    }

    /// <inheritdoc />
    public bool TryGetLearnedLeader(string groupId, out LeaderRoute route) => _learned.TryGetValue(groupId, out route);

    /// <inheritdoc />
    /// <remarks>
    /// The wait runs on the election clock of the group. The state publishes a route change when it grants authority, steps down, or observes a
    /// higher term, so each of them ends the wait at once.
    /// </remarks>
    public async ValueTask<bool> WaitForAuthorityAsync(string groupId, TimeSpan timeout, CancellationToken cancellationToken)
    {
        if (!_registry.TryGetState(groupId, out var state))
            return false;

        var clock = state.Clock;
        var started = clock.GetTimestamp();
        while (true)
        {
            // The version is read before the check, so a change published between the check and the wait ends the wait at once.
            var version = state.RouteChanged.Version;
            var view = state.ReadRoute();
            if (view.HasAuthority || !view.LedWithoutAuthority || view.HighestObservedTerm > view.Term)
                return view.HasAuthority;

            var remaining = timeout - clock.GetElapsedTime(started);
            var result = remaining <= TimeSpan.Zero
                ? TimedWaitResult.TimedOut
                : await state.RouteChanged.WaitAsync(version, remaining, clock, cancellationToken).ConfigureAwait(false);
            ThrowIfCanceled(result, cancellationToken);
            if (result != TimedWaitResult.Signaled)
                return state.ReadRoute().HasAuthority;
        }
    }

    /// <inheritdoc />
    /// <remarks>The wait runs on the election clock of the group and ends as soon as its state publishes a route change that names a leader.</remarks>
    public async ValueTask<bool> WaitForLeaderAsync(string groupId, TimeSpan timeout, CancellationToken cancellationToken) =>
        !string.IsNullOrEmpty((await WaitForRouteAsync(groupId, (timeout, null), cancellationToken).ConfigureAwait(false)).NodeId);

    /// <inheritdoc />
    public ValueTask<LeaderRoute> WaitForLeaderChangeAsync(string groupId, LeaderRoute previous, TimeSpan timeout, CancellationToken cancellationToken) => WaitForRouteAsync(
        groupId,
        (timeout > TimeSpan.Zero ? timeout : TimeSpan.Zero, previous.Term),
        cancellationToken);

    /// <summary>Ends the wait of a caller by an exception when its token was canceled: the caller of a request observes its own cancellation.</summary>
    /// <param name="result">How the wait ended.</param>
    /// <param name="cancellationToken">The token of the wait.</param>
    /// <exception cref="OperationCanceledException">The wait was canceled.</exception>
    private static void ThrowIfCanceled(TimedWaitResult result, CancellationToken cancellationToken)
    {
        if (result == TimedWaitResult.Canceled)
            throw new OperationCanceledException(cancellationToken);
    }

    /// <summary>Forgets the learned leader of a group when it names the node of a route that failed, in the term of the route or below.</summary>
    /// <param name="groupId">Replica group identifier.</param>
    /// <param name="route">The route that answered as stale or could not be reached.</param>
    private void Forget(string groupId, in LeaderRoute route)
    {
        if (_learned.TryGetValue(groupId, out var learned) && string.Equals(learned.NodeId, route.NodeId, StringComparison.Ordinal) && learned.Term <= route.Term)
            _ = _learned.TryRemove(new KeyValuePair<string, LeaderRoute>(groupId, learned));
    }

    private async ValueTask<LeaderRoute> WaitForRouteAsync(string groupId, (TimeSpan Timeout, ulong? AfterTerm) wait, CancellationToken cancellationToken)
    {
        if (!_registry.TryGetState(groupId, out var state))
            return default;

        var clock = state.Clock;
        var started = clock.GetTimestamp();
        while (true)
        {
            cancellationToken.ThrowIfCancellationRequested();

            // The version is read before the check, so a change published between the check and the wait ends the wait at once.
            var version = state.RouteChanged.Version;
            if (TryGetLeader(groupId, out var route) && (wait.AfterTerm == null || route.Term > wait.AfterTerm.Value))
                return route;

            // A spent finite timeout becomes zero: a remainder of exactly -1 ms would otherwise read as an infinite wait.
            var remaining = wait.Timeout;
            if (wait.Timeout != Timeout.InfiniteTimeSpan)
            {
                remaining -= clock.GetElapsedTime(started);
                if (remaining <= TimeSpan.Zero)
                    return default;
            }

            var result = await state.RouteChanged.WaitAsync(version, remaining, clock, cancellationToken).ConfigureAwait(false);
            ThrowIfCanceled(result, cancellationToken);
        }
    }
}
