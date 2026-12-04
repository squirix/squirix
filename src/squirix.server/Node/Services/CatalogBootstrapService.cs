using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Transport.Binary;

namespace Squirix.Server.Node.Services;

/// <summary>Proposes the disk-authorized genesis once the metadata group elects a leader.</summary>
internal sealed class CatalogBootstrapService : NodeWorkerBase
{
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(200);
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupCommitters _committers;
    private readonly TimeProvider _clock;

    internal CatalogBootstrapService(CatalogHostState catalog, ReplicaGroupCommitters committers, TimeProvider clock)
    {
        _catalog = catalog;
        _committers = committers;
        _clock = clock;
    }

    protected override async Task ExecuteAsync(CancellationToken stoppingToken)
    {
        var genesis = _catalog.Genesis;
        var state = _catalog.State;
        if (genesis == null || state == null)
            throw new InvalidOperationException("The catalog bootstrap worker requires open metadata storage.");

        var request = new CatalogLogCommand(CatalogLogCommand.CurrentVersion, genesis.Manifest.ClusterId, 0, 0, CatalogOperation.Genesis, genesis.Digest, null, null);
        while (!stoppingToken.IsCancellationRequested && state.Current?.Membership == null)
        {
            if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is { } committer)
            {
                try
                {
                    _ = await committer.CommitCatalogAsync(request, stoppingToken).ConfigureAwait(false);
                }
                catch (ServerCallException exception) when (exception.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
                {
                    // A later attempt uses the new term and the same disk-bound manifest.
                }
                catch (SquirixException exception) when (exception.Code == SquirixErrorCode.CommitOutcomeUnknown)
                {
                    // The next pass observes the applied state or retries the same manifest.
                }
            }

            await Task.Delay(RetryInterval, _clock, stoppingToken).ConfigureAwait(false);
        }
    }
}
