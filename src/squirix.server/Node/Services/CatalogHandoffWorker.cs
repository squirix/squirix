using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;

namespace Squirix.Server.Node.Services;

/// <summary>Advances independent range transfers only during the owning metadata leadership tenure.</summary>
internal sealed class CatalogHandoffWorker : NodeWorkerBase
{
    private static readonly TimeSpan Idle = TimeSpan.FromMilliseconds(200);
    private readonly CatalogHostState _catalog;
    private readonly TimeProvider _clock;
    private readonly ReplicaGroupCommitters _committers;
    private readonly int _concurrency;
    private readonly RangeHandoffEvents _events;
    private readonly CatalogHandoffLoad _load;
    private readonly RangeHandoffDriver.Peers _rangePeers;

    internal CatalogHandoffWorker(
        CatalogHostState catalog,
        ReplicaGroupCommitters committers,
        TimeProvider clock,
        RangeHandoffEvents events,
        CatalogHandoffLoad load,
        TopologyOptions options,
        RangeHandoffDriver.Peers rangePeers)
    {
        _catalog = catalog;
        _committers = committers;
        _rangePeers = rangePeers;
        _clock = clock;
        _events = events;
        _load = load;
        _concurrency = options.RebalanceConcurrency;
    }

    internal static bool Retryable(Exception error) => error is IOException or ServerCallException { StatusCode: FrameStatus.Unavailable or FrameStatus.FailedPrecondition }
        or SquirixException { Code: SquirixErrorCode.CommitOutcomeUnknown or SquirixErrorCode.TooManyRequests };

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        try
        {
            while (!stoppingToken.IsCancellationRequested)
            {
                await RunAuthorizedAsync(stoppingToken).ConfigureAwait(false);

                await Task.Delay(Idle, _clock, stoppingToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
        {
            // The host stopped this worker.
        }
    }

    private async Task RunAuthorizedAsync(CancellationToken stoppingToken)
    {
        if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is { Tenure: { Authorized: true } tenure } metadata)
        {
            using var term = CancellationTokenSource.CreateLinkedTokenSource(stoppingToken, tenure.Token);
            var decisions = new CatalogHandoffBatch(metadata, tenure, _rangePeers.DecideAsync);

            // Planning can cross a term change or a hard resource limit. Recheck before proposing a reservation.
            var peers = _rangePeers with
            {
                DecideAsync = _concurrency >= 2 ? decisions.SubmitAsync : _rangePeers.DecideAsync,
                CanReserve = (state, plan) => ReferenceEquals(metadata.Tenure, tenure) && tenure.Authorized &&
                                              RangeBatchScheduler.AllowsReservation(state, _load.ObserveCatalog(metadata).Pressure) &&
                                              _rangePeers.CanReserve?.Invoke(state, plan) == true,
            };
            var worker = new RangeHandoffWorker(_clock, _catalog.LocalNodeId, _concurrency, peers, _events);
            await worker.RunAsync(
                () => ReferenceEquals(metadata.Tenure, tenure) && tenure.Authorized ? metadata.Applier.Catalog?.Current : null,
                () => _load.ObserveCatalog(metadata),
                term.Token).ConfigureAwait(false);
        }
    }
}
