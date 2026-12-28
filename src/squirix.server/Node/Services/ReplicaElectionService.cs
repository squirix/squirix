using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Storage.Replication;
using Squirix.Server.Threading;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Runs the election driver of every replica group this node serves, so a group whose leader goes silent elects another.</summary>
/// <remarks>
/// Registered only with automatic failover on a host whose network replication is activated. Each group of three or more replicas gets
/// one loop: it steps its driver, reports what the step did when it changed, and waits for the next step or for a higher term that wakes
/// the driver. Groups of fewer replicas get no loop: their owner leads them statically. A loop that faults stops the others, and the
/// service ends with its fault once they have ended; host shutdown ends every loop normally and stops every driver, which leaves its
/// group a follower without authority. The loops end at the start of a graceful stop (<see cref="HostStopping" />), before the web server
/// drains the requests in flight: a led group stops heartbeating and loses its authority at once, so its followers elect a new leader
/// while this node finishes those requests (#1092).
/// </remarks>
internal sealed class ReplicaElectionService : NodeWorkerBase
{
    /// <summary>The log of each election event that names only its group and term.</summary>
    private static readonly FrozenDictionary<ElectionEvent, Action<IServerLogger, string, ulong>> TermEventLogs =
        new Dictionary<ElectionEvent, Action<IServerLogger, string, ulong>>
        {
            [ElectionEvent.PreVoteLost] = ReplicaElectionLog.ReplicaElectionPreVoteLost,
            [ElectionEvent.VoteLost] = ReplicaElectionLog.ReplicaElectionVoteLost,
            [ElectionEvent.Elected] = ReplicaElectionLog.ReplicaElectionElected,
            [ElectionEvent.Authorized] = ReplicaElectionLog.ReplicaElectionAuthorized,
            [ElectionEvent.PromotionPending] = ReplicaElectionLog.ReplicaElectionPromotionPending,
            [ElectionEvent.RetirePending] = ReplicaElectionLog.ReplicaElectionRetirePending,
            [ElectionEvent.TermObserved] = ReplicaElectionLog.ReplicaElectionTermObserved,
            [ElectionEvent.TermNotDurable] = ReplicaElectionLog.ReplicaElectionTermNotDurable,
        }.ToFrozenDictionary();

    private readonly ReplicaRpcHeader _header;
    private readonly IReplicaLeadership _leadership;
    private readonly IReplicaGroupLocator _locator;
    private readonly IServerLogger<ReplicaElectionService> _log;
    private readonly ReplicaGroupRegistry _registry;
    private readonly IReplicaVoteGateway _votes;

    /// <summary>Initializes a new instance of the <see cref="ReplicaElectionService" /> class.</summary>
    /// <param name="registry">The registry of the served groups, their logs, and their election states.</param>
    /// <param name="locator">The replica group locator naming the members of each group.</param>
    /// <param name="votes">The vote RPCs to the other members.</param>
    /// <param name="leadership">The leader side the drivers hand won terms to.</param>
    /// <param name="identity">The topology fingerprint and generation of the vote RPCs, and this node as their sender.</param>
    /// <param name="log">Logger of the election events.</param>
    internal ReplicaElectionService(
        ReplicaGroupRegistry registry,
        IReplicaGroupLocator locator,
        IReplicaVoteGateway votes,
        IReplicaLeadership leadership,
        (ReadOnlyMemory<byte> Fingerprint, ulong Generation, string SelfId) identity,
        IServerLogger<ReplicaElectionService> log)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(locator);
        ArgumentNullException.ThrowIfNull(votes);
        ArgumentNullException.ThrowIfNull(leadership);
        ArgumentException.ThrowIfNullOrWhiteSpace(identity.SelfId);
        ArgumentNullException.ThrowIfNull(log);
        _registry = registry;
        _locator = locator;
        _votes = votes;
        _leadership = leadership;
        _header = new ReplicaRpcHeader(string.Empty, identity.Fingerprint, identity.Generation, 0, string.Empty, identity.SelfId);
        _log = log;
    }

    /// <summary>Initializes the token signaled at the start of a graceful host stop, before the hosted services stop; none unless set.</summary>
    internal CancellationToken HostStopping { private get; init; }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        if (_locator.ReplicaCount < 3)
            return;

        using var stopping = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, HostStopping);
        if (_registry.ExplicitMetadataGenesis)
            await ReplicaGroupLoops.RunDynamicAsync(_registry, StartDynamicElectionAsync, stopping).ConfigureAwait(false);
        else
            await RunStaticGroupsAsync(stopping).ConfigureAwait(false);
        if (stoppingToken.IsCancellationRequested || HostStopping.IsCancellationRequested)
            ReplicaElectionLog.ReplicaElectionStopped(_log);
    }

    /// <summary>Returns the stable name of a denial for the election log.</summary>
    /// <param name="denial">The denial.</param>
    /// <returns>The snake-case denial name.</returns>
    /// <exception cref="ArgumentOutOfRangeException">The denial is not a named value.</exception>
    private static string DenialName(FailoverDenial denial) => denial switch
    {
        FailoverDenial.None => "none",
        FailoverDenial.Disabled => "disabled",
        FailoverDenial.SingleNode => "single_node",
        FailoverDenial.ReplicaFactorTooLow => "replica_factor_too_low",
        FailoverDenial.NoMajority => "no_majority",
        FailoverDenial.LogNotCaughtUp => "log_not_caught_up",
        FailoverDenial.StaleTerm => "stale_term",
        FailoverDenial.Unseeded => "unseeded",
        FailoverDenial.Incomplete => "incomplete",
        FailoverDenial.ApplyBlocked => "apply_blocked",
        FailoverDenial.ApplyUnassessed => "apply_unassessed",
        _ => throw new ArgumentOutOfRangeException(nameof(denial), denial, "Unsupported failover denial."),
    };

    private ReplicaGroupElection CreateElection(string groupId, IFollowerLog log, string[] members) =>
        new(_registry.StateFor(groupId), log, _votes, _leadership, members, _header with { GroupId = groupId });

    /// <summary>Steps the driver of one group until the host stops.</summary>
    /// <param name="election">The driver of the group.</param>
    /// <param name="stoppingToken">The host stopping token, also canceled when the loop of another group failed.</param>
    /// <returns>A task that completes when the host stopped.</returns>
    private async Task DriveAsync(ReplicaGroupElection election, CancellationToken stoppingToken)
    {
        var state = _registry.StateFor(election.GroupId);
        ElectionOutcome? reported = null;
        var blockLogged = 0L;
        try
        {
            var running = true;
            while (running)
            {
                var outcome = await election.StepAsync(stoppingToken).ConfigureAwait(false);

                // A block is reported once per episode of the flag, however many rounds the node then sits out.
                var blocked = outcome is { Event: ElectionEvent.Denied, Denial: FailoverDenial.ApplyBlocked };
                var episodes = state.ApplyBlock.Episodes;
                if (blocked ? episodes != blockLogged : outcome != reported && outcome.Event != ElectionEvent.None)
                {
                    Report(election, in outcome);
                    reported = outcome;
                    blockLogged = blocked ? episodes : blockLogged;
                }

                running = await state.WaitAsync(election.NextDelay(), stoppingToken).ConfigureAwait(false) != TimedWaitResult.Canceled;
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Host shutdown, or the loop of another group failed: the service reports the stop once.
        }
        finally
        {
            if (HostStopping.IsCancellationRequested && LeadershipTransfer.Enabled)
                await ReplicaGroupElection.GracefulStop.StopAndTransferAsync(election).ConfigureAwait(false);
            else
                election.Stop();
        }
    }

    /// <summary>Logs what a step of the election driver did.</summary>
    /// <param name="election">The group driver that completed the step.</param>
    /// <param name="outcome">The outcome of the step.</param>
    /// <exception cref="ArgumentOutOfRangeException">The event is not one of the election events.</exception>
    private void Report(ReplicaGroupElection election, in ElectionOutcome outcome)
    {
        var groupId = election.GroupId;
        if (outcome.TransferSourceTerm != 0)
            ReplicaElectionLog.TransferProcessed(_log, groupId, outcome.TransferSourceTerm);

        if (TermEventLogs.TryGetValue(outcome.Event, out var log))
        {
            log(_log, groupId, outcome.Term);
            return;
        }

        if (outcome.Event == ElectionEvent.Denied)
            ReportDenied(groupId, in outcome);
        else if (outcome.Event == ElectionEvent.SteppedDown)
            ReportSteppedDown(election, in outcome);
        else if (outcome.Event == ElectionEvent.ApplyTimedOut)
            ReplicaElectionLog.ReplicaElectionApplyTimedOut(_log, groupId, outcome.Term, outcome.Waited);
        else if (outcome.Event == ElectionEvent.AppendTimedOut)
            ReplicaElectionLog.ReplicaElectionAppendTimedOut(_log, groupId, outcome.Term, outcome.Waited);
        else if (outcome.Event != ElectionEvent.None)
            throw new ArgumentOutOfRangeException(nameof(outcome), outcome.Event, "Unsupported election event.");
    }

    private void ReportDenied(string groupId, in ElectionOutcome outcome)
    {
        if (outcome.Denial == FailoverDenial.ApplyBlocked)
        {
            ReplicaElectionLog.ReplicaElectionApplyBlocked(_log, groupId, outcome.Term);
            return;
        }

        var denial = DenialName(outcome.Denial);
        ReplicaElectionLog.ReplicaElectionDenied(_log, groupId, outcome.Term, denial);
    }

    /// <summary>Logs a step-down: a leadership that got no authority within its deadline names how long it waited.</summary>
    /// <param name="election">The group driver that retired the term.</param>
    /// <param name="outcome">The outcome of the step.</param>
    private void ReportSteppedDown(ReplicaGroupElection election, in ElectionOutcome outcome)
    {
        if (outcome.Waited > TimeSpan.Zero)
            ReplicaElectionLog.ReplicaElectionAuthorityTimedOut(_log, election.GroupId, outcome.Term, outcome.Waited);
        else
            ReplicaElectionLog.ReplicaElectionSteppedDown(_log, election.GroupId, outcome.Term, Enum.GetName(election.LastExit) ?? "Unknown");
    }

    private Task RunStaticGroupsAsync(CancellationTokenSource stopping)
    {
        var groupIds = _registry.GroupIds;
        var loops = new List<Task>(groupIds.Count);
        for (var i = 0; i < groupIds.Count; i++)
        {
            if (_registry.TryGetLog(groupIds[i], out var log))
                loops.Add(DriveAsync(CreateElection(groupIds[i], log, _locator.GetReplicaMembers(groupIds[i])), stopping.Token));
            else
                ReplicaElectionLog.ReplicaElectionNoLog(_log, groupIds[i]);
        }

        return ReplicaGroupLoops.AwaitAllAsync(loops, stopping);
    }

    private Task StartDynamicElectionAsync(string groupId, CancellationToken token)
    {
        if (!_registry.TryGetLog(groupId, out var log))
        {
            ReplicaElectionLog.ReplicaElectionNoLog(_log, groupId);
            return Task.CompletedTask;
        }

        if (_registry.IsLearner(groupId))
            return WaitForVotingAsync(groupId, log, token);

        // A restored journal can remain open until reconciliation retires it. Use the same
        // membership snapshot for the local voter check and for the election driver.
        var members = _locator.GetReplicaMembers(groupId);
        return members.AsSpan().Contains(_header.SenderNodeId) ? DriveAsync(CreateElection(groupId, log, members), token) : Task.CompletedTask;
    }

    private async Task WaitForVotingAsync(string groupId, IFollowerLog log, CancellationToken token)
    {
        var state = _registry.StateFor(groupId);
        while (!token.IsCancellationRequested)
        {
            var status = await log.GetStatusAsync(token).ConfigureAwait(false);
            if (status.VotingConfiguration is { } configuration && configuration.CanVote(_header.SenderNodeId))
            {
                string[] members = [.. configuration.Members];
                var election = CreateElection(groupId, log, members);
                await DriveAsync(election, token).ConfigureAwait(false);
                return;
            }

            await Task.Delay(state.Options.HeartbeatInterval, state.Clock, token).ConfigureAwait(false);
        }
    }
}
