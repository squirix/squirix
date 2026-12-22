using System;
using System.Collections.Concurrent;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Logging;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;

namespace Squirix.Server.Node.Services;

/// <summary>The appliers of every replica group this node serves, the group it owns included.</summary>
/// <remarks>
/// One applier exists per served group for the whole node lifetime, so its applied index survives resyncs and a change of the group's
/// driver. Exactly one driver calls the catch-up of an applier: the committer while this node leads the group, the apply loop of the group
/// otherwise; the log maintenance pass flushes its applied index. Once the outcomes of a group log are rebuilt, its applier records the
/// outcome of every entry it applies.
/// </remarks>
[ThreadSafe]
internal sealed class ReplicaGroupAppliers
{
    private readonly ConcurrentDictionary<string, ReplicaGroupApplier> _appliers = new(StringComparer.Ordinal);
    private readonly ReplicaGroupRegistry _registry;
    private readonly Func<CatalogCheckpoint?>? _catalog;
    private readonly Func<string, ReplicaGroupApplier> _create;

    /// <summary>Initializes a new instance of the <see cref="ReplicaGroupAppliers" /> class.</summary>
    /// <param name="registry">Replica group registry of this node; each of its groups gets an applier.</param>
    /// <param name="local">Local cache pipeline the committed entries are applied to.</param>
    /// <param name="nodeId">Identifier of this node, the node label of the metrics.</param>
    /// <param name="log">Logger of the appliers.</param>
    /// <param name="metrics">Replication metrics counting the inconsistent records.</param>
    /// <param name="owners">Validates ownership of evicted keys on every apply.</param>
    /// <param name="snapshot">The local cache key walk used to clear absent target values.</param>
    /// <param name="catalog">Applied range decisions used to resolve replicated ownership.</param>
    /// <param name="payload">Access to the cache under the participant apply lease.</param>
    /// <param name="rangeWork">Shared host scheduling limits for all range participants.</param>
    internal ReplicaGroupAppliers(
        ReplicaGroupRegistry registry,
        IRequestCache<StoredValue> local,
        string nodeId,
        IServerLogger<ReplicaGroupAppliers> log,
        ReplicationMetrics metrics,
        INodeLocator? owners = null,
        ICacheSnapshotReader<StoredValue>? snapshot = null,
        Func<CatalogCheckpoint?>? catalog = null,
        RangeTransferPayload? payload = null,
        RangeHostWork? rangeWork = null)
    {
        ArgumentNullException.ThrowIfNull(registry);
        ArgumentNullException.ThrowIfNull(local);
        ArgumentException.ThrowIfNullOrWhiteSpace(nodeId);
        ArgumentNullException.ThrowIfNull(log);
        ArgumentNullException.ThrowIfNull(metrics);
        _registry = registry;
        _catalog = catalog;
        RangeWork = rangeWork ?? new RangeHostWork();
        var cluster = registry.EntryPolicy.RangeCluster;
        var preview = registry.EntryPolicy.IsDynamic && !cluster.HasValue;
        _create = groupId => new ReplicaGroupApplier(local, log, groupId, nodeId, metrics)
        {
            Owners = owners,
            RangeCluster = groupId == CatalogLogCommand.GroupId ? null : cluster,
            RangeParticipant = cluster.HasValue && catalog != null && payload != null && Guid.TryParseExact(groupId, "N", out var data)
                ? new RangeParticipant(cluster.Value, data, catalog, payload, PersistRangeSourceAsync) { Work = RangeWork, Telemetry = Telemetry }
                : null,
            SourceAuthority = preview && !string.Equals(groupId, CatalogLogCommand.GroupId, StringComparison.Ordinal)
                ? new ReplicaSourceAuthority(owners as ISlotEpochAuthority, groupId)
                : null,
            TargetActivation = preview && snapshot != null && owners is ISlotEpochAuthority epochs
                ? new ReplicaTargetActivation(local, snapshot, LocalApplied, epochs) { PersistSource = PersistSourceAsync }
                : null,
            SourceRetirement = preview && snapshot != null && local is IReplicaCacheMutations<StoredValue> replica
                ? new ReplicaSourceRetirement(replica, snapshot)
                : null,
            ReplicaGroup = registry.EntryPolicy.IsDynamic && Guid.TryParseExact(groupId, "N", out var group) ? group : Guid.Empty,
        };
        var served = registry.GroupIds;
        for (var i = 0; i < served.Count; i++)
            _ = _appliers.GetOrAdd(served[i], _create);
        NodeId = nodeId;
    }

    internal IJournalDurabilityCoordinator? Durability { private get; init; }

    /// <summary>Gets the identifiers of the served groups, in registry order.</summary>
    internal IReadOnlyList<string> GroupIds => _registry.GroupIds;

    internal RangeTelemetry? Telemetry { get; init; }

    internal RangeHostWork RangeWork { get; }

    /// <summary>Gets the identifier of this node, the node label of the metrics.</summary>
    internal string NodeId { get; }

    /// <summary>Gets the applier of a served group.</summary>
    /// <param name="groupId">Replica group identifier.</param>
    /// <returns>The applier.</returns>
    /// <exception cref="KeyNotFoundException">This node does not serve the group.</exception>
    internal ReplicaGroupApplier For(string groupId) => _registry.ExplicitMetadataGenesis && _registry.TryGetLog(groupId, out _)
        ? _appliers.GetOrAdd(groupId, _create)
        : _appliers[groupId];

    internal async Task WaitForReplayEffectsAsync(CancellationToken token)
    {
        if (!_registry.EntryPolicy.IsDynamic)
            return;

        foreach (var (_, applier) in _appliers)
        {
            using var settled = await applier.ReplayEffectGate.LockAsync(token).ConfigureAwait(false);
        }
    }

    internal void AttachCatalog(CatalogReplicaState catalog) =>
        _appliers.GetOrAdd(CatalogLogCommand.GroupId, _create).Catalog = catalog;

    internal async Task PersistRangeSourceAsync(Storage.Replication.RangeTransferRecord activation, CancellationToken token)
    {
        var source = activation.Identity.Parent.Owner.ToString("N");
        if (!_registry.TryGetLog(source, out _))
        {
            // Registration can lag the catalog during restart. Only a current placement can prove the source is remote.
            var group = activation.Identity.Parent.Owner;
            if (_catalog?.Invoke() is not { } catalog || catalog.ClusterId != activation.Identity.Cluster ||
                activation.Decision is not { } decision || catalog.Revision < decision.Index ||
                (!RangeGroupLifecycle.IsRetired(catalog, group) && catalog.Groups?.FindPlacement(group)?.IsAssigned(NodeId) != false))
                throw new ReplicaUnseededException("Waiting for the range source assignment and local journal.");

            return;
        }

        var applier = For(source);
        var record = applier.RangePrefix?.ForkReplay().Latest(activation.Identity.Attempt);
        if (!RangeHandoffProof.CoversActivation(record, activation, applier.AppliedIndex))
            throw new ReplicaUnseededException("Waiting for the local source to apply the exact range fence.");

        await PersistSourceAsync(source, activation.Freeze.Index, token).ConfigureAwait(false);
    }

    private async Task PersistSourceAsync(string source, ulong freeze, CancellationToken token)
    {
        if (Durability is not { } durability || !_registry.TryGetLog(source, out var sourceLog))
            throw new InvalidOperationException("The local source log is unavailable for activation.");

        // Never enter the other group's driver gate. Opposite transfers may activate concurrently.
        var status = await sourceLog.GetStatusAsync(token).ConfigureAwait(false);
        if (status.LastAppliedIndex >= freeze)
            return;

        await durability.AwaitDurabilityCommitAsync(token).ConfigureAwait(false);
        var result = await sourceLog.AdvanceAppliedAsync(freeze, token).ConfigureAwait(false);
        if (!result.Success)
            throw new InvalidOperationException($"The local source freeze was refused: {result.RefusalCode}.");
    }

    private ulong? LocalApplied(string group) => _registry.TryGetLog(group, out _) ? For(group).AppliedIndex : null;
}
