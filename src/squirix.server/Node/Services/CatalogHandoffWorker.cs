using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Advances independent slot transfers only during the owning metadata leadership tenure.</summary>
internal sealed class CatalogHandoffWorker : NodeWorkerBase
{
    private const int RangeLimit = 64;
    private const int PerVoterLimit = 4;
    private static readonly TimeSpan Idle = TimeSpan.FromMilliseconds(200);
    private static readonly TimeSpan PendingRetry = TimeSpan.FromMilliseconds(25);

    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupCommitters _committers;
    private readonly CatalogHandoffPeerClient _peers;
    private readonly RangeHandoffDriver.Peers? _rangePeers;
    private readonly TimeProvider _clock;
    private readonly CatalogHandoffEvents _events;
    private readonly CatalogHandoffLoad _load;
    private readonly int _concurrency;
    private readonly int? _diagnosticSlot;

    internal CatalogHandoffWorker(
        CatalogHostState catalog,
        ReplicaGroupCommitters committers,
        CatalogHandoffPeerClient peers,
        TimeProvider clock,
        CatalogHandoffEvents events,
        CatalogHandoffLoad load,
        TopologyOptions options,
        RangeHandoffDriver.Peers? rangePeers = null)
    {
        _catalog = catalog;
        _committers = committers;
        _peers = peers;
        _rangePeers = rangePeers;
        _clock = clock;
        _events = events;
        _load = load;
        _concurrency = options.RebalanceConcurrency;
        _diagnosticSlot = options.RebalanceDiagnosticSlot;
    }

    internal static int SchedulingPriority(CatalogTransferClaim claim) => claim.Batch switch
    {
        { DecisionIndex: > 0 } => 0,
        not null => 1,
        _ => claim.Cursor != null ? 2 : 3,
    };

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is { Tenure: { Authorized: true } tenure } metadata)
                {
                    using var term = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, tenure.Token);
                    if (_catalog.Manifest.Version != GenesisManifest.RangeVersion)
                    {
                        await RunLeaderAsync(metadata, term).ConfigureAwait(false);
                    }
                    else if (_rangePeers != null)
                    {
                        var worker = new RangeHandoffWorker(_clock, _catalog.LocalNodeId, _concurrency, _rangePeers, _events.Ranges);
                        await worker.RunAsync(
                            () => ReferenceEquals(metadata.Tenure, tenure) && tenure.Authorized ? metadata.Applier.Catalog?.Current : null,
                            () => CatalogHandoffLoad.ObserveGroup(metadata) | _load.ObserveProcess(),
                            term.Token).ConfigureAwait(false);
                    }
                }

                await Task.Delay(Idle, _clock, stoppingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // The host stopped this worker.
        }
    }

    private static async Task<(bool Progress, bool Retrying)> RemoveCompletedAsync(List<ActiveTransfer> active)
    {
        var progress = false;
        var retrying = false;
        for (var i = active.Count - 1; i >= 0; i--)
        {
            var work = active[i].Work;
            if (!work.IsCompleted)
                continue;

            active.RemoveAt(i);
            var advanced = await work.ConfigureAwait(false);
            progress |= advanced;
            retrying |= !advanced;
        }

        return (progress, retrying);
    }

    internal static bool Retryable(Exception error) =>
        error is IOException or ServerCallException { StatusCode: FrameStatus.Unavailable or FrameStatus.FailedPrecondition } or
            SquirixException { Code: SquirixErrorCode.CommitOutcomeUnknown or SquirixErrorCode.TooManyRequests };

    private static bool OnVoter(CatalogGroupDirectory groups, CatalogTransferClaim claim, string voter) =>
        (groups.FindPlacement(claim.Source) is { } source && source.EffectiveVoters.AsSpan().Contains(voter)) ||
        (groups.FindPlacement(claim.Target) is { } target && target.EffectiveVoters.AsSpan().Contains(voter));

    private static bool VoterHasCapacity(CatalogGroupDirectory groups, List<ActiveTransfer> active, string voter)
    {
        var count = 0;
        foreach (var pending in CollectionsMarshal.AsSpan(active))
        {
            if (OnVoter(groups, pending.Claim, voter) && ++count >= PerVoterLimit)
                return false;
        }

        return true;
    }

    private static bool GroupHasCapacity(CatalogGroupDirectory groups, List<ActiveTransfer> active, Guid group)
    {
        if (groups.FindPlacement(group) is not { } placement)
            return false;

        foreach (var voter in placement.EffectiveVoters)
        {
            if (!VoterHasCapacity(groups, active, voter))
                return false;
        }

        return true;
    }

    private static bool CanSchedule(CatalogCheckpoint catalog, List<ActiveTransfer> active, CatalogTransferClaim claim)
    {
        var sharingGroup = 0;
        foreach (var work in CollectionsMarshal.AsSpan(active))
        {
            if (work.Claim.Slot == claim.Slot)
                return false;

            if (SharesGroup(work.Claim, claim) && ++sharingGroup >= CatalogTransferLedger.MaximumAttemptsPerGroup)
                return false;
        }

        return GroupHasCapacity(catalog.Groups!, active, claim.Source) && GroupHasCapacity(catalog.Groups!, active, claim.Target);
    }

    private static bool SharesGroup(CatalogTransferClaim left, CatalogTransferClaim right) =>
        left.Source == right.Source || left.Target == right.Source || left.Source == right.Target || left.Target == right.Target;

    private static int CountAttempts(ImmutableArray<CatalogTransferClaim> transfers, List<ActiveTransfer> active)
    {
        var attempts = 0;
        foreach (var claim in transfers)
        {
            if (claim.Batch != null)
                attempts++;
        }

        foreach (var work in CollectionsMarshal.AsSpan(active))
        {
            if (work.Claim.Batch == null && CatalogTransferLedger.Find(transfers, work.Claim.Slot) is { Batch: null })
                attempts++;
        }

        return attempts;
    }

    private async Task RunLeaderAsync(ReplicaGroupCommitter metadata, CancellationTokenSource lifetime)
    {
        var token = lifetime.Token;
        var active = new List<ActiveTransfer>();
        var throttle = new CatalogHandoffThrottle(_concurrency, _clock);
        var nextSlot = 0;
        try
        {
            while (!token.IsCancellationRequested)
            {
                var (progress, retrying) = await RemoveCompletedAsync(active).ConfigureAwait(false);
                var pressure = CatalogHandoffLoad.ObserveGroup(metadata) | _load.ObserveProcess();
                if (retrying)
                    pressure |= HandoffPressure.Quorum;

                throttle.Observe(progress, pressure);
                if (_catalog.Current is { Groups: not null, Slots: not null } catalog)
                {
                    nextSlot = ScheduleByPriority(metadata, catalog, active, nextSlot, throttle, retrying, token);

                    // A committed handoff must finish even when the cluster has only its initial groups.
                    if (catalog.Groups.Placements.Length > 3 && throttle.CanStart && active.Count < throttle.Limit &&
                        await TryReserveAsync(metadata, catalog, token).ConfigureAwait(false))
                        continue;
                }

                if (!progress)
                    await WaitForWorkAsync(active, token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // A replacement metadata leader reconstructs work from the committed catalog.
        }
        finally
        {
            await lifetime.CancelAsync().ConfigureAwait(false);
            var pending = new Task[active.Count];
            for (var i = 0; i < pending.Length; i++)
                pending[i] = active[i].Work;

            await Task.WhenAll(pending).ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        }
    }

    private int ScheduleByPriority(
        ReplicaGroupCommitter metadata, CatalogCheckpoint catalog, List<ActiveTransfer> active, int nextSlot, CatalogHandoffThrottle throttle, bool retrying, CancellationToken token)
    {
        var lastPriority = throttle.CanStart ? 3 : 1;

        // After a refusal, rotate over all started batches before retrying the same blocked decision.
        // A single drain permit must not strand another frozen slot. New attempts still run last.
        for (var priority = retrying ? 1 : 0; priority <= lastPriority; priority++)
            nextSlot = Schedule(metadata, catalog, active, (nextSlot, priority, retrying && priority == 1), throttle, token);

        return nextSlot;
    }

    private int Schedule(
        ReplicaGroupCommitter metadata, CatalogCheckpoint catalog, List<ActiveTransfer> active, (int Next, int Priority, bool DrainTogether) scan, CatalogHandoffThrottle throttle, CancellationToken token)
    {
        var limit = throttle.DrainLimit;
        var nextSlot = scan.Next;
        var transfers = catalog.Transfers;
        var attempts = CountAttempts(transfers, active);
        var first = 0;
        while (first < transfers.Length && transfers[first].Slot < nextSlot)
            first++;

        for (var offset = 0; offset < transfers.Length && active.Count < limit; offset++)
        {
            var claim = transfers[(first + offset) % transfers.Length];
            if ((scan.DrainTogether ? claim.Batch == null : SchedulingPriority(claim) != scan.Priority) ||
                (claim.Batch == null && (attempts >= throttle.Limit || !CatalogTransferLedger.CanBegin(transfers, claim))) ||
                !CanSchedule(catalog, active, claim))
                continue;

            active.Add(new ActiveTransfer(claim, TryAdvanceAsync(metadata, catalog, claim, new TransferBudget(throttle.KeyBudget, throttle.ByteBudget, throttle.ReadAhead, throttle.CanPrecopy), token)));
            attempts += claim.Batch == null ? 1 : 0;
            nextSlot = claim.Slot + 1;
        }

        return nextSlot;
    }

    private async Task WaitForWorkAsync(List<ActiveTransfer> active, CancellationToken token)
    {
        if (active.Count == 0)
        {
            await Task.Delay(_catalog.Current is { Transfers.IsEmpty: false } ? PendingRetry : Idle, _clock, token).ConfigureAwait(false);
            return;
        }

        var pending = new Task[active.Count + 1];
        for (var i = 0; i < active.Count; i++)
            pending[i] = active[i].Work;

        pending[^1] = Task.Delay(PendingRetry, _clock, token);
        _ = await Task.WhenAny(pending).ConfigureAwait(false);
    }

    private async Task<bool> TryReserveAsync(ReplicaGroupCommitter metadata, CatalogCheckpoint catalog, CancellationToken token)
    {
        var eligible = ImmutableArray.CreateBuilder<Guid>();
        foreach (var group in catalog.Groups!.Placements)
        {
            if (group.Proof == null || group.Learner is { Promotion: null })
                return false;

            eligible.Add(group.Plan.GroupId);
        }

        var limit = _diagnosticSlot == null ? RangeLimit : 1;
        var move = CatalogPlacement.PlanAvailableRange(catalog.Slots!, eligible.DrainToImmutable(), catalog.Transfers, limit, _diagnosticSlot);
        if (move is not { } planned)
            return false;

        var claim = new CatalogTransferCommand(
            CatalogTransferAction.Claim, planned.Range.Start, 0, 0, planned.Source, planned.Target, planned.Epoch, Range: planned.Range);
        try
        {
            return await metadata.CommitTransferAsync(catalog.ClusterId, claim, token).ConfigureAwait(false);
        }
        catch (Exception error) when (Retryable(error))
        {
            return false;
        }
    }

    private async Task<bool> TryAdvanceAsync(
        ReplicaGroupCommitter metadata, CatalogCheckpoint catalog, CatalogTransferClaim current, TransferBudget budget, CancellationToken token)
    {
        try
        {
            return await AdvanceAsync(metadata, catalog, current, budget, token).ConfigureAwait(false);
        }
        catch (Exception error) when (Retryable(error))
        {
            return false;
        }
    }

    private async Task<bool> AdvanceAsync(
        ReplicaGroupCommitter metadata, CatalogCheckpoint catalog, CatalogTransferClaim current, TransferBudget budget, CancellationToken token)
    {
        if (current.Batch is { } batch)
        {
            var pending = new CatalogHandoffBatch(catalog.ClusterId, metadata, catalog.Groups!, current, batch, _peers, budget.ReadAhead)
            {
                AllowPrecopy = budget.AllowPrecopy,
            };
            var advanced = await pending.AdvanceAsync(token).ConfigureAwait(false);
            if (advanced)
                ObserveBatch(catalog.ClusterId, current, batch);

            return advanced;
        }

        var interval = new HandoffInterval(current.Slot, current.Source, current.Target, current.Epoch, current.ClaimIndex, 0, current.Cursor, null);
        var bounds = await _peers.SendAsync(
            catalog.Groups!,
            new HandoffPeerRequest { Cluster = catalog.ClusterId, Intent = interval, Step = HandoffPeerStep.Plan, Sequence = budget.Keys, PlanningBytes = budget.Bytes },
            token)
            .ConfigureAwait(false);
        if (bounds == null)
            return false;

        var begin = new CatalogTransferCommand(CatalogTransferAction.BeginBatch, interval.Slot, interval.ClaimIndex, 0, Upper: bounds.Boundary, CursorIndex: current.CursorIndex);
        var began = await metadata.CommitTransferAsync(catalog.ClusterId, begin, token).ConfigureAwait(false);
        if (began && _catalog.Current is { } published && CatalogTransferLedger.Find(published.Transfers, interval.Slot)?.Batch is { } started)
            _events.Observe(interval with { AttemptIndex = started.AttemptIndex, Upper = started.Upper }, "begun");

        return began;
    }

    private void ObserveBatch(Guid cluster, CatalogTransferClaim claim, CatalogTransferBatch batch)
    {
        var interval = new HandoffInterval(claim.Slot, claim.Source, claim.Target, claim.Epoch, claim.ClaimIndex, batch.AttemptIndex, claim.Cursor, batch.Upper);
        if (batch.Decision != null || batch.IsAborted)
            _events.Observe(interval, batch.IsAborted ? "aborted" : "activated");
        else if (_catalog.Current is { } published && published.ClusterId == cluster &&
                 CatalogTransferLedger.Find(published.Transfers, claim.Slot)?.Batch is { Decision: not null } committed &&
                 committed.AttemptIndex == batch.AttemptIndex)
            _events.Observe(interval, "decision");
    }

    private readonly record struct TransferBudget(int Keys, int Bytes, int ReadAhead, bool AllowPrecopy);

    private sealed record ActiveTransfer(CatalogTransferClaim Claim, Task<bool> Work);
}
