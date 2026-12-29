using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangePlacementWorker
{
    private sealed class LeadershipTransfers
    {
        private readonly Lock _cooldownLock = new();
        private (ulong Term, ulong Completed, long Observed) _cooldown;

        internal async Task<CommandResult> TransferAsync(
            RangePlacementWorker worker,
            TransferLeadershipCommand edit,
            CatalogCheckpoint state,
            ReplicaGroupCommitter leader,
            CancellationToken token)
        {
            var queue = state.Ranges!.Metadata.Placement;
            if (leader.Tenure is not { Authorized: true } tenure || CoolingDown(worker._clock, in queue, tenure.Term))
                return GroupCommands.Refuse(state, CommandCode.PlacementBusy);

            var dispatched = false;
            try
            {
                var samples = await worker._exchange.CollectAsync(state, tenure.Term, token).ConfigureAwait(false);
                if (samples == null || TransferLeadershipCommand.PlanTransfer(state, edit.Request, samples, worker._clock) is not { } plan ||
                    !await worker._peers.CheckLeadershipAsync(state, plan, token).ConfigureAwait(false))
                    return GroupCommands.Refuse(state, CommandCode.ChangeRefused);

                if (!LeadershipReceipt.Fits(state.Ranges.Metadata.Transfers.Add(new LeadershipReceipt(plan, state.Revision + 1))))
                    return GroupCommands.Refuse(state, CommandCode.HistoryFull);

                var fence = new RangePlacementFence(tenure, state, worker._clock, RangePlacementFence.OldestSample(samples));
                var command = new CatalogLogCommand(
                    CatalogLogCommand.RangeVersion,
                    state.ClusterId,
                    0,
                    0,
                    CatalogOperation.TransferLeadership,
                    null,
                    null,
                    null,
                    Intent: new RangePlacementIntentCommand(state.Revision, plan, AfterCooldown: queue.CompletedAt));
                dispatched = true;
                var (applied, _) = await leader.CommitStampedCatalogAsync(command, fence, token).ConfigureAwait(false);
                return edit.Resolve(applied) ?? GroupCommands.Refuse(applied, CommandCode.ChangeRefused);
            }
            catch (Exception error) when (!token.IsCancellationRequested && Uncertain(error))
            {
                if (!dispatched)
                    return GroupCommands.Refuse(state, CommandCode.QuorumUnavailable);
            }

            try
            {
                if (await worker.ConfirmCatalogAsync(token).ConfigureAwait(false) is { } read && edit.Resolve(read.State) is { } retained)
                    return retained;
            }
            catch (Exception error) when (!token.IsCancellationRequested && Uncertain(error))
            {
                // A failed barrier cannot turn a possibly committed operation into a refusal.
            }

            return GroupCommands.Refuse(state, CommandCode.Unknown);
        }

        internal bool CoolingDown(TimeProvider clock, in RangePlacementQueue queue, ulong term)
        {
            lock (_cooldownLock)
            {
                if (_cooldown.Term != term || _cooldown.Completed != queue.CompletedAt)
                    _cooldown = (term, queue.CompletedAt, clock.GetTimestamp());
                return queue.Blocked(clock, _cooldown.Observed);
            }
        }

        private static bool Uncertain(Exception error) => CatalogHandoffWorker.Retryable(error) ||
            error is TimeoutException or OperationCanceledException or ServerCallException { StatusCode: FrameStatus.DeadlineExceeded or FrameStatus.Aborted };
    }
}
