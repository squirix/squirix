using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Services;

/// <summary>Periodically maintains the replica group logs this node serves so neither their memory nor their files grow without bound.</summary>
/// <remarks>
/// Each pass first maintains every group this node leads: it persists the committer's in-memory applied index once the cache journal
/// holds the applied entries durably, which releases their payloads from memory; that runs outside the commit gate, so writes never wait
/// on it. It then compacts the led log once it reaches a threshold, as one step under the commit gate; each led group gets at most one
/// compaction wait budget for its followers and its commit gate, so a group stalled on its gate holds back no other; the compaction itself is
/// never cut short. Afterwards it persists the applied
/// index of every follower group the same way and compacts that group's log through it once the log reaches a threshold. A change of a
/// group's compaction outcome is logged once, not on every pass. A failed step of one group is retried on the next pass without holding back the other groups; a follower
/// group's failure is logged when it starts or changes, not on every pass. Every pass also sweeps the expired idempotency outcomes of each served group. The service runs on the host lifetime and stops with it.
/// </remarks>
internal sealed class ReplicaLogCompactionService : NodeWorkerBase
{
    private readonly ReplicaGroupAppliers _appliers;
    private readonly ReplicaGroupCommitters _committers;
    private readonly IJournalDurabilityCoordinator _durability;

    /// <summary>The type of the maintenance failure last reported per follower group; the passes run one at a time, on the service loop only.</summary>
    private readonly Dictionary<string, Type> _failed = [with(StringComparer.Ordinal)];

    private readonly TimeSpan _interval;
    private readonly IServerLogger<ReplicaLogCompactionService> _log;
    private readonly ReplicationMetrics _metrics;
    private readonly ReplicaLogCompactionPolicy _policy;
    private readonly ReplicaGroupRegistry _registry;

    /// <summary>The follower groups whose pass a leadership skips, logged once until a pass runs again; written by the service loop only.</summary>
    private readonly HashSet<string> _skipped = [with(StringComparer.Ordinal)];

    /// <summary>The compaction outcome last reported per group; the passes run one at a time, on the service loop only.</summary>
    private readonly Dictionary<string, ReplicaLogCompactionOutcome> _reported = [with(StringComparer.Ordinal)];

    private readonly TimeProvider _timeProvider;

    /// <summary>Initializes a new instance of the <see cref="ReplicaLogCompactionService" /> class.</summary>
    /// <param name="committers">The committers of the led groups.</param>
    /// <param name="durability">The node cache journal the group applies write to.</param>
    /// <param name="schedule">The maintenance schedule and the compaction thresholds.</param>
    /// <param name="metrics">The replication metrics counting compactions and skipped compactions.</param>
    /// <param name="followers">
    /// The appliers of the served groups, those of the groups this node does not lead being persisted and compacted after the led logs, and
    /// the replica group registry holding the follower group logs.
    /// </param>
    /// <param name="log">Logger reporting compaction outcome changes and failed passes.</param>
    /// <param name="timeProvider">Time source for the delay between passes.</param>
    internal ReplicaLogCompactionService(
        ReplicaGroupCommitters committers,
        IJournalDurabilityCoordinator durability,
        (ReplicaLogCompactionOptions Options, ReplicaLogCompactionPolicy Policy) schedule,
        ReplicationMetrics metrics,
        (ReplicaGroupAppliers Appliers, ReplicaGroupRegistry Registry) followers,
        IServerLogger<ReplicaLogCompactionService> log,
        TimeProvider timeProvider)
    {
        ArgumentNullException.ThrowIfNull(committers);
        ArgumentNullException.ThrowIfNull(durability);
        ArgumentNullException.ThrowIfNull(schedule.Options);
        ArgumentNullException.ThrowIfNull(metrics);
        ArgumentNullException.ThrowIfNull(followers.Appliers);
        ArgumentNullException.ThrowIfNull(followers.Registry);
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(timeProvider);
        _committers = committers;
        _durability = durability;
        _interval = schedule.Options.Interval;
        _policy = schedule.Policy;
        _metrics = metrics;
        _appliers = followers.Appliers;
        _registry = followers.Registry;
        _log = log;
        _timeProvider = timeProvider;
    }

    /// <summary>Runs one maintenance pass: the led group logs first, then the applied index and the log of every follower group.</summary>
    /// <param name="stoppingToken">The host stopping token.</param>
    /// <returns>A task that completes when every group was maintained or its failure was logged.</returns>
    /// <remarks>The service loop is the only production caller; tests run a pass directly instead of waiting for the interval.</remarks>
    internal async Task RunOnceAsync(CancellationToken stoppingToken)
    {
        // A group that takes no writes keeps up to a retry window of outcomes until something touches its store, so every pass sweeps them.
        var served = _appliers.GroupIds;
        for (var i = 0; i < served.Count; i++)
        {
            if (_registry.TryGetLog(served[i], out var servedLog))
                servedLog.Idempotency.Expire();
        }

        var led = _committers.LedCommitters;
        for (var i = 0; i < led.Count; i++)
            await MaintainLedLogAsync(led[i], stoppingToken).ConfigureAwait(false);

        var groupIds = _appliers.GroupIds;
        for (var i = 0; i < groupIds.Count; i++)
        {
            if (!_committers.Leads(groupIds[i]))
                await MaintainFollowerLogAsync(groupIds[i], stoppingToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (true)
            {
                await Task.Delay(_interval, _timeProvider, stoppingToken).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
                if (stoppingToken.IsCancellationRequested)
                    return;

                await RunOnceAsync(stoppingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // Host shutdown during a pass: the in-memory applied index is persisted by the next start's passes; a restart re-applies what it lacks.
        }
    }

    /// <summary>Persists the applied index of one led group, then compacts its log once it reaches a threshold.</summary>
    /// <param name="committer">The committer of the group.</param>
    /// <param name="stoppingToken">The host stopping token.</param>
    /// <returns>A task that completes when the group was maintained or its failure was logged.</returns>
    private async Task MaintainLedLogAsync(ReplicaGroupCommitter committer, CancellationToken stoppingToken)
    {
        try
        {
            await committer.FlushAppliedAsync(_durability, stoppingToken).ConfigureAwait(false);
            var participant = committer.Applier.RangeParticipant as RangeParticipant;
            bool required = participant != null && participant.Work.Pressured &&
                _registry.TryGetLog(committer.GroupId, out var log) &&
                _policy.IsPastRetentionLimit(await log.GetRetentionAsync(stoppingToken).ConfigureAwait(false));
            using var snapshot = participant?.Work.TrySnapshot(required);
            if (participant != null && snapshot == null)
                return;
            Report(committer.GroupId, await committer.CompactOwnedLogAsync(_policy, _durability, stoppingToken).ConfigureAwait(false));
        }
        catch (Exception exception) when (exception is IOException or InvalidOperationException && !stoppingToken.IsCancellationRequested)
        {
            // Storage and journal faults are retried on the next pass; unexpected exceptions still fault the service so the host fails
            // fast instead of silently retaining every applied entry.
            ReplicaMaintenanceLog.ReplicaLogMaintenanceRetry(_log, committer.GroupId, exception);
        }
    }

    /// <summary>
    /// Persists the applied index of one follower group once the cache journal holds its applied entries durably, then compacts the
    /// group log through it.
    /// </summary>
    /// <param name="groupId">Replica group identifier.</param>
    /// <param name="stoppingToken">The host stopping token.</param>
    /// <returns>A task that completes when the group was maintained or its failure was logged.</returns>
    private async Task MaintainFollowerLogAsync(string groupId, CancellationToken stoppingToken)
    {
        var applier = _appliers.For(groupId);
        if (!_registry.TryGetLog(groupId, out var log))
            return;

        // A committer leading the group by election maintains the log under its commit gate: the group is skipped meanwhile.
        if (!applier.DriverLease.TryEnterPass())
        {
            if (_skipped.Add(groupId))
                ReplicaMaintenanceLog.ReplicaPassSkippedWhileLeading(_log, groupId, "maintenance");

            return;
        }

        _ = _skipped.Remove(groupId);

        try
        {
            await applier.FlushAsync(log, _durability, stoppingToken).ConfigureAwait(false);
            var participant = applier.RangeParticipant as RangeParticipant;
            bool required = participant != null && participant.Work.Pressured &&
                _policy.IsPastRetentionLimit(await log.GetRetentionAsync(stoppingToken).ConfigureAwait(false));
            using var snapshot = participant?.Work.TrySnapshot(required);
            if (participant != null && snapshot == null)
                return;
            Report(groupId, await ReplicaLogCompactionStep.RunFollowerAsync(log, _policy, stoppingToken).ConfigureAwait(false));
        }
        catch (Exception exception) when (exception is IOException or InvalidOperationException && !stoppingToken.IsCancellationRequested)
        {
            // The same policy as a led log: a fault of one group is retried on the next pass and holds back no other group.
            // The same fault can repeat on every pass for long, so it is logged when it starts or changes, not on every retry.
            if (!_failed.TryGetValue(groupId, out var failed) || failed != exception.GetType())
                ReplicaMaintenanceLog.ReplicaLogMaintenanceRetry(_log, groupId, exception);

            _failed[groupId] = exception.GetType();
            return;
        }
        finally
        {
            applier.DriverLease.ExitPass();
        }

        _ = _failed.Remove(groupId);
    }

    private void Report(string groupId, ReplicaLogCompactionOutcome outcome)
    {
        var name = ReplicaLogCompactionOutcomeNames.Of(outcome);
        if (outcome is ReplicaLogCompactionOutcome.Compacted or ReplicaLogCompactionOutcome.CompactedPastFollower)
            _metrics.ReportCompaction(_appliers.NodeId, groupId, name);
        else if (outcome != ReplicaLogCompactionOutcome.BelowThreshold)
            _metrics.ReportCompactionSkipped(_appliers.NodeId, groupId, name);

        if (_reported.TryGetValue(groupId, out var reported) && reported == outcome)
            return;

        _reported[groupId] = outcome;
        if (outcome == ReplicaLogCompactionOutcome.SnapshotTooLarge)
            ReplicaMaintenanceLog.ReplicaLogCompactionSnapshotTooLarge(_log, groupId);
        else if (outcome == ReplicaLogCompactionOutcome.CompactedPastFollower)
            ReplicaMaintenanceLog.ReplicaLogCompactedPastFollower(_log, groupId);
        else
            ReplicaMaintenanceLog.ReplicaLogCompactionChanged(_log, groupId, name);
    }
}
