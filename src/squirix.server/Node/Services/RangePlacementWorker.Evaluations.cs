using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Threading;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangePlacementWorker
{
    private sealed class EvaluationCoordinator
    {
        private EvaluationDecision _decision = new();
        private PlacementEvaluation? _owned;
        private long _started;
        private ReplicaLeaderTenure? _tenure;

        internal AsyncLock Gate { get; } = new();

        internal async Task<CommandResult> ClaimAsync(
            RangePlacementWorker worker,
            RebalanceCommand edit,
            ReplicaGroupCommitter leader,
            CatalogLogCommand command,
            CancellationToken token)
        {
            var tenure = leader.Tenure;
            if (worker._catalog.Current?.Ranges?.Metadata is { Evaluations.IsDefault: false } metadata &&
                !PlacementEvaluation.Fits(metadata.Evaluations.Add(command.Evaluation! with { Accepted = edit.Request.ExpectedCatalogRevision + 1, Term = tenure?.Term ?? 0 })))
                return new CommandResult(CommandCode.HistoryFull, edit.ClusterId, edit.Request.ExpectedCatalogRevision);

            try
            {
                var (state, index) = await leader.CommitStampedCatalogAsync(command, null, token).ConfigureAwait(false);
                var claim = state.Ranges!.Metadata.PendingEvaluation;
                if (claim != null && claim.Accepted == index && claim.Attempt == command.Evaluation!.Attempt && tenure?.Term == claim.Term)
                {
                    _decision = new EvaluationDecision();
                    _owned = claim;
                    _tenure = tenure;
                    _started = worker._clock.GetTimestamp();
                }

                return edit.Resolve(state) ?? GroupCommands.Refuse(state, CommandCode.ChangeRefused);
            }
            catch (Exception error) when (!token.IsCancellationRequested && Uncertain(error))
            {
                // A read can recover the reference, never the right to score an ambiguous attempt.
            }

            try
            {
                if (await worker.ConfirmCatalogAsync(token).ConfigureAwait(false) is { } read && edit.Resolve(read.State) is { } retained)
                    return retained;
            }
            catch (Exception error) when (!token.IsCancellationRequested && Uncertain(error))
            {
                // The next leader reconciles the claim after confirming the committed prefix.
            }

            return new CommandResult(CommandCode.Unknown, edit.ClusterId);
        }

        internal async Task ReconcileAsync(RangePlacementWorker worker, CancellationToken token)
        {
            try
            {
                if (await worker.ConfirmCatalogAsync(token).ConfigureAwait(false) is not { } read ||
                    read.State.Ranges!.Metadata.PendingEvaluation is not { } claim || read.Leader.Tenure is not { Authorized: true } tenure)
                    return;

                var result = Decide(read.State, claim, tenure, worker._clock);
                if (result == EvaluationResult.Waiting)
                    return;

                // Consume before collecting. Failure after this point can only recover evidence or close as unknown.
                _owned = null;
                _tenure = null;
                using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(token, tenure.Token);
                var (decision, fence) = result == EvaluationResult.Pending
                    ? await EvaluateAsync(worker, read.State, claim, tenure, lifetime.Token).ConfigureAwait(false)
                    : (claim with { Result = result }, null);
                if (decision.Result == EvaluationResult.Pending)
                {
                    _owned = claim;
                    _tenure = tenure;
                    return;
                }

                var command = RebalanceCommand.Entry(read.State, decision);
                _ = await read.Leader.CommitCatalogAsync(command, fence, lifetime.Token).ConfigureAwait(false);
            }
            catch (Exception error) when (!token.IsCancellationRequested && Uncertain(error))
            {
                Volatile.Write(ref worker._latest, null);
            }
        }

        private static bool Uncertain(Exception error) => CatalogHandoffWorker.Retryable(error) ||
            error is TimeoutException or OperationCanceledException or ServerCallException { StatusCode: FrameStatus.DeadlineExceeded or FrameStatus.Aborted };

        private async Task<(PlacementEvaluation Decision, RangePlacementFence? Fence)> EvaluateAsync(
            RangePlacementWorker worker,
            CatalogCheckpoint state,
            PlacementEvaluation claim,
            ReplicaLeaderTenure tenure,
            CancellationToken token)
        {
            var samples = await worker._exchange.CollectAsync(state, tenure.Term, token).ConfigureAwait(false);
            token.ThrowIfCancellationRequested();
            if (worker._catalog.Current?.Revision != state.Revision)
                return (claim with { Result = EvaluationResult.Superseded }, null);

            var report = worker._planner.Observe(state, tenure.Term, samples ?? [], true);
            _ = worker._exchange.Reservations.Observe(state, tenure.Term, samples);
            var decision = _decision.Observe(state, claim, report, samples, worker._clock);
            if (samples is not { Length: > 0 })
                return (decision, null);

            var observations = new ClusterObservations(samples, worker._clock);
            var oldest = observations.OldestSample;
            Volatile.Write(ref worker._latest, report with { OldestSample = oldest, Observations = observations });
            return (decision, new RangePlacementFence(tenure, state, worker._clock, oldest));
        }

        private EvaluationResult Decide(CatalogCheckpoint state, PlacementEvaluation claim, ReplicaLeaderTenure tenure, TimeProvider clock)
        {
            var metadata = state.Ranges!.Metadata;
            return claim switch
            {
                _ when claim != _owned || !ReferenceEquals(tenure, _tenure) || claim.Term != tenure.Term => EvaluationResult.Unknown,
                _ when state.Revision != claim.Accepted => EvaluationResult.Superseded,
                _ when metadata.Policy.Paused => EvaluationResult.Paused,
                _ when metadata.Policy.ObserveOnly => EvaluationResult.ObserveOnly,
                _ when metadata.Placement.Pending != null || metadata.Expansion is { Completed: 0 } => EvaluationResult.Busy,
                _ when clock.GetElapsedTime(_started) < RangeSamplingPolicy.Duration => EvaluationResult.Waiting,
                _ => EvaluationResult.Pending,
            };
        }
    }
}
