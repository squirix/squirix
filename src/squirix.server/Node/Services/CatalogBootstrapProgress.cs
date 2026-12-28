using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Coalesces startup hints for the single catalog worker. Only that worker counts consecutive commits.</summary>
internal sealed class CatalogBootstrapProgress
{
    private const int MaxBootstrapBurst = 8;
    private readonly Func<CatalogCheckpoint?>? _catalog;
    private readonly ReplicaApplySignal _progress = new();
    private int _burst;

    internal CatalogBootstrapProgress(Func<CatalogCheckpoint?>? catalog)
    {
        _catalog = catalog;
    }

    internal enum Step
    {
        /// <summary>No proposal is ready. A local readiness notification can resume work.</summary>
        Waiting = 0,

        /// <summary>The current leader committed a bootstrap transition.</summary>
        Advanced = 1,

        /// <summary>The proposal made no verified progress. Wait before proposing again.</summary>
        Retry = 2,
    }

    internal void OnCatalogPublished(CatalogCheckpoint? previous, CatalogCheckpoint current)
    {
        // Followers can open newly declared groups. A log index alone does not imply progress.
        if (current.Ranges is not { Revision: > 0 } && (current.Groups?.Placements.Length ?? 0) > (previous?.Groups?.Placements.Length ?? 0))
            _progress.Notify();
    }

    internal void OnLeaderEntry()
    {
        if (_catalog?.Invoke() is { Ranges.Revision: 0 })
            _progress.Notify();
    }

    internal Task WaitAsync(Step step, TimeSpan delay, TimeProvider clock, CancellationToken token)
    {
        if (step == Step.Advanced && ++_burst < MaxBootstrapBurst)
            return Task.CompletedTask;

        _burst = 0;

        // Neither a pending notification nor a new one may bypass the burst limit or rejection backoff.
        return step == Step.Waiting ? _progress.WaitAsync(delay, clock, token) : Task.Delay(delay, clock, token);
    }
}
