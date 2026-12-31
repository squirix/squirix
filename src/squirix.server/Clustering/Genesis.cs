using System;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;

namespace Squirix.Server.Clustering;

/// <summary>Creates shared startup configuration for dynamic clusters.</summary>
public static class Genesis
{
    /// <summary>Validates the complete founding placement and serializes the shared range manifest without starting a server.</summary>
    /// <param name="options">The founding identities, replication settings and resource budgets.</param>
    /// <returns>Canonical JSON for <see cref="SquirixServerOptions.GenesisManifestPath"/> on every founding host.</returns>
    /// <exception cref="ArgumentNullException">The options are null.</exception>
    /// <exception cref="InvalidDataException">The manifest is invalid or the initial placement exceeds its budget.</exception>
    public static string CreateManifest(GenesisOptions options) =>
        JsonSerializer.Serialize(Build(options).ResolveBootstrap(null), CatalogGenesisJsonContext.Default.GenesisManifest);

    /// <summary>Validates the shared manifest before writing UTF-8 JSON.</summary>
    /// <param name="path">Destination file.</param>
    /// <param name="options">The same configuration used by all founding hosts.</param>
    /// <param name="cancellationToken">Cancels the write.</param>
    /// <returns>The file write.</returns>
    public static Task SaveManifestAsync(string path, GenesisOptions options, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return File.WriteAllTextAsync(path, CreateManifest(options), cancellationToken);
    }

    internal static GenesisManifest Build(GenesisOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        if (options.Members.IsDefaultOrEmpty || options.Members.Length != options.ReplicaCount || options.ReplicaCount is < 3 or > 5)
            throw new InvalidDataException("A founding member is required for each of three to five data replicas.");

        var voters = ImmutableArray.CreateBuilder<CatalogNodeIdentity>();
        var members = ImmutableArray.CreateBuilder<CatalogNodeIdentity>();
        var hosts = ImmutableArray.CreateBuilder<RangePlacementBudgetHost>(options.Members.Length);
        foreach (var node in options.Members)
        {
            if (node is not { Capacity: not null, ReplicaDemand: not null })
                throw new InvalidDataException("Each founding member requires capacity and per-replica demand.");

            var identity = new CatalogNodeIdentity(node.NodeId, node.Incarnation, node.PeerAddress, node.NativeAddress, node.RespAddress);
            (node.IsMetadataVoter ? voters : members).Add(identity);
            hosts.Add(CreateHost(node));
        }

        hosts.Sort(static (left, right) => StringComparer.Ordinal.Compare(left.NodeId, right.NodeId));
        var budget = new RangePlacementBudget(
            1,
            options.ReplicaCount,
            options.MaxDataGroups,
            options.MinimumFailureDomains,
            options.MinimumSurvivingReplicas,
            hosts.MoveToImmutable());
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, options.ClusterId, voters.ToImmutable())
        {
            EnableLeadershipTransfers = options.EnableLeadershipTransfers,
            EnablePlacementEvaluations = options.EnablePlacementEvaluations,
            DataMembers = members.ToImmutable(),
            InitialGroups = options.InitialGroupCount,
            NamespaceCapacity = options.NamespaceCapacity,
            PlacementBudget = budget,
        }.Canonicalize();
        _ = RangeGroupAdmission.Initial(manifest);
        var digest = CatalogGenesisStore.ComputeDigest(manifest);
        foreach (var member in manifest.Members)
            _ = CatalogGenesisStore.EncodeIdentity(new CatalogGenesisFile(member.NodeId, member.Incarnation, manifest, digest));

        return manifest;
    }

    private static RangePlacementBudgetHost CreateHost(GenesisMember node)
    {
        return new RangePlacementBudgetHost(
            node.NodeId,
            node.Incarnation,
            node.HostId,
            node.FailureDomain,
            true,
            node.MaxReplicas,
            node.MaxPreferredLeaders,
            node.Capacity.Snapshot(),
            node.ReservedResources?.Snapshot() ?? default,
            node.ReplicaDemand.Snapshot())
        {
            Foreground = node.ForegroundBudget is { } budget
                ? new RangeForegroundBudget(
                    budget.DiskWriteBytesPerSecond,
                    budget.ReservedDiskWriteBytesPerSecond,
                    budget.BaselineP99LatencyTicks,
                    budget.BaselineRequestsPerSecond)
                : null,
        };
    }
}
