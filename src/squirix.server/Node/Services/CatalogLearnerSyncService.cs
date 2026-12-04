using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

/// <summary>Repairs catalog-authorized nonvoters from the current leader without giving them a quorum slot.</summary>
internal sealed class CatalogLearnerSyncService : NodeWorkerBase
{
    private static readonly TimeSpan RetryInterval = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan AttemptBudget = TimeSpan.FromSeconds(20);
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupCommitters _committers;
    private readonly ReplicaStateTransfers _transfers;
    private readonly TimeProvider _clock;

    internal CatalogLearnerSyncService(CatalogHostState catalog, ReplicaGroupCommitters committers, ReplicaStateTransfers transfers, TimeProvider clock)
    {
        _catalog = catalog;
        _committers = committers;
        _transfers = transfers;
        _clock = clock;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                var current = _catalog.Current;
                if (current != null && CatalogMetadataLearners.Pending(current.MetadataLearners) is { } meta &&
                    _committers.FindAuthorized(CatalogLogCommand.GroupId) is { Tenure: { Authorized: true } metadataTenure } metadata)
                    await SyncAsync(metadata, meta, metadataTenure, stoppingToken).ConfigureAwait(false);

                if (current?.Groups is { } groups)
                {
                    foreach (var placement in groups.Placements)
                    {
                        if (placement.Learner is { Promotion: null } learner && _committers.FindAuthorized(placement.StorageId) is { } committer &&
                            committer.Tenure is { Authorized: true } tenure)
                            await SyncAsync(committer, learner, tenure, stoppingToken).ConfigureAwait(false);
                    }
                }

                await Task.Delay(RetryInterval, _clock, stoppingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // The host stopped this worker.
        }
    }

    private async Task SyncAsync(ReplicaGroupCommitter committer, CatalogLearnerAssignment learner, ReplicaLeaderTenure tenure, CancellationToken stoppingToken)
    {
        using var budget = new CancellationTokenSource(AttemptBudget, _clock);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, tenure.Token, budget.Token);
        try
        {
            await _transfers.SyncLearnerAsync(committer, learner, tenure.Term, attempt.Token).ConfigureAwait(false);
        }
        catch (SquirixException exception) when (exception.Code is SquirixErrorCode.TooManyRequests or SquirixErrorCode.CommitOutcomeUnknown)
        {
            // The committed prefix will be checked again against the next coordinator.
        }
        catch (OperationCanceledException) when (!stoppingToken.IsCancellationRequested && (budget.IsCancellationRequested || tenure.Token.IsCancellationRequested))
        {
            // The remaining work is picked up by the next pass or by the next elected leader.
        }
    }
}
