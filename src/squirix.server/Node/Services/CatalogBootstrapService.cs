using System;
using System.Collections.Immutable;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Errors;
using Squirix.Server.Node.Hosting;
using Squirix.Transport.Binary;

namespace Squirix.Server.Node.Services;

/// <summary>Reconciles committed genesis, placement and first serving slots.</summary>
internal sealed class CatalogBootstrapService : NodeWorkerBase
{
    private static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(200);
    private readonly CatalogHostState _catalog;
    private readonly ReplicaGroupRegistry _registry;
    private readonly ReplicaGroupCommitters _committers;
    private readonly TimeProvider _clock;

    internal CatalogBootstrapService(CatalogHostState catalog, ReplicaGroupRegistry registry, ReplicaGroupCommitters committers, TimeProvider clock)
    {
        _catalog = catalog;
        _registry = registry;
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
        var plans = CatalogInitialPlacement.CreatePlans(genesis.Manifest);
        while (!stoppingToken.IsCancellationRequested)
        {
            var current = state.Current;
            await OpenLocalGroupsAsync(genesis.LocalNodeId, current?.Groups, stoppingToken).ConfigureAwait(false);
            if (_committers.FindAuthorized(CatalogLogCommand.GroupId) is { } committer && current?.Slots == null)
                await BootstrapAsync(committer, request, current, plans, stoppingToken).ConfigureAwait(false);

            await Task.Delay(RetryInterval, _clock, stoppingToken).ConfigureAwait(false);
        }
    }

    private async Task BootstrapAsync(
        ReplicaGroupCommitter committer, CatalogLogCommand genesis, CatalogCheckpoint? current, ImmutableArray<CatalogGroupPlan> plans, CancellationToken token)
    {
        try
        {
            if (current?.Membership == null)
            {
                _ = await committer.CommitCatalogAsync(genesis, token).ConfigureAwait(false);
                return;
            }

            var command = await NextPlacementAsync(genesis, current.Groups, plans, token).ConfigureAwait(false);
            if (command != null)
                _ = await committer.CommitCatalogAsync(command, token).ConfigureAwait(false);
        }
        catch (ServerCallException exception) when (exception.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition)
        {
            // The next pass observes the new elected term.
        }
        catch (SquirixException exception) when (exception.Code is SquirixErrorCode.CommitOutcomeUnknown or SquirixErrorCode.TooManyRequests)
        {
            // The next pass observes the exact applied state or retries the stable operation.
        }
    }

    private async Task<CatalogLogCommand?> NextPlacementAsync(
        CatalogLogCommand genesis, CatalogGroupDirectory? groups, ImmutableArray<CatalogGroupPlan> plans, CancellationToken token)
    {
        var pending = genesis with { GenesisDigest = null };
        foreach (var plan in plans)
        {
            if (groups?.FindPlan(plan.GroupId) == null)
                return pending with { Operation = CatalogOperation.DeclareGroup, Plan = plan };
        }

        var owners = ImmutableArray.CreateBuilder<Guid>(plans.Length);
        foreach (var plan in plans)
        {
            if (!groups!.HasProof(plan.GroupId))
            {
                var ready = await ObserveAsync(plan, token).ConfigureAwait(false);
                return ready == null ? null : pending with { Operation = CatalogOperation.GroupReady, Proof = ready };
            }

            owners.Add(plan.GroupId);
        }

        return pending with { Operation = CatalogOperation.PublishSlots, InitialOwners = owners.MoveToImmutable() };
    }

    private async Task<CatalogGroupProof?> ObserveAsync(CatalogGroupPlan plan, CancellationToken token)
    {
        if (!_registry.TryGetLog(plan.StorageId, out var log))
            return null;

        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        return await _catalog.ObserveGroupAsync(plan.GroupId, log, status.CurrentTerm, token).ConfigureAwait(false);
    }

    private async Task OpenLocalGroupsAsync(string nodeId, CatalogGroupDirectory? groups, CancellationToken token)
    {
        if (groups == null)
            return;

        foreach (var placement in groups.Placements)
        {
            var plan = placement.Plan;
            if (plan.Voters.AsSpan().Contains(nodeId) && !_registry.TryGetLog(plan.StorageId, out _))
                await _registry.AddCatalogGroupAsync(plan, token).ConfigureAwait(false);
        }
    }
}
