using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;

namespace Squirix.Server.Node.Services;

/// <summary>Reconciles committed placement work independently of telemetry and optional plan admission.</summary>
internal sealed class RangeRelocationWorker : NodeWorkerBase
{
    private readonly ReplicaGroupCommitters _committers;
    private readonly CatalogHandoffPeerClient _peers;
    private readonly CatalogLearnerProofObserver _observer;
    private readonly TimeProvider _clock;
    private RangeLeadershipDriver? _driver;
    private ulong _term;

    internal RangeRelocationWorker(
        ReplicaGroupCommitters committers,
        CatalogHandoffPeerClient peers,
        CatalogLearnerProofObserver observer,
        TimeProvider clock)
    {
        _committers = committers;
        _peers = peers;
        _observer = observer;
        _clock = clock;
    }

    internal async Task ReconcileAsync(CancellationToken token)
    {
        if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is not { Tenure: { Authorized: true } tenure } metadata ||
            metadata.Applier.Catalog?.Current is not { Ranges.Metadata.Placement.Pending: { } intent } current)
            return;

        if (_term != tenure.Term)
        {
            _term = tenure.Term;
            _driver = new RangeLeadershipDriver(_clock);
        }

        using var lifetime = CancellationTokenSource.CreateLinkedTokenSource(token, tenure.Token);
        try
        {
            await metadata.ConfirmReadAsync(lifetime.Token).ConfigureAwait(false);
            if (!Current())
                return;
            var proposal = intent.Kind switch
            {
                RangePlacementKind.Leader => await _driver!.NextAsync(current, intent, _peers.ProbeLeadershipAsync, lifetime.Token).ConfigureAwait(false),
                RangePlacementKind.Replica => await RangeReplicaRelocation.NextAsync(current, intent, _observer.ObserveRelocationAsync, lifetime.Token).ConfigureAwait(false),
                _ => RangePlacementRangeDriver.Next(current, intent),
            };

            if (proposal != null && Current())
                _ = await metadata.CommitCatalogAsync(proposal, lifetime.Token).ConfigureAwait(false);
        }
        catch (Exception error) when (!token.IsCancellationRequested &&
            (CatalogHandoffWorker.Retryable(error) || error is TimeoutException or OperationCanceledException))
        {
            // The next tenure reads replicated state before retrying an ambiguous catalog append.
        }

        return;

        bool Current()
        {
            return ReferenceEquals(metadata.Tenure, tenure) && tenure.Authorized &&
            metadata.Applier.Catalog?.Current?.Revision == current.Revision;
        }
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(250), _clock);
        while (await timer.WaitForNextTickAsync(stoppingToken).ConfigureAwait(false))
            await ReconcileAsync(stoppingToken).ConfigureAwait(false);
    }
}
