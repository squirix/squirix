using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server;

/// <summary>Builds offline replica diagnostics without starting a node.</summary>
public static class ReplicaDoctor
{
    /// <summary>Builds an offline replica diagnostics report from durable state only.</summary>
    /// <param name="options">The validated server options describing the configured topology.</param>
    /// <param name="dataDirectory">The node data directory holding the catalog and group metadata.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The diagnostic report.</returns>
    /// <exception cref="ArgumentException">Thrown when <paramref name="options" /> fails validation.</exception>
    public static Task<ReplicaDoctorReport> BuildReportAsync(SquirixServerOptions options, string dataDirectory, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentException.ThrowIfNullOrEmpty(dataDirectory);
        options.Validate();
        return BuildReportCoreAsync(options, dataDirectory, cancellationToken);
    }

    private static async Task<ReplicaDoctorReport> BuildReportCoreAsync(SquirixServerOptions options, string dataDirectory, CancellationToken cancellationToken)
    {
        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (RangeVolume.ReadCluster(dataDirectory) is not { } cluster)
                return InspectUnmarked(options, dataDirectory);

            if (!options.UsesClusterCatalog)
                return new ReplicaDoctorReport(true, ["A range cluster volume cannot be opened as Standalone."]);

            dataDirectory = Path.Join(dataDirectory, RangeVolume.DataName);
            if (LegacyVolume.HasStamp(dataDirectory))
                return new ReplicaDoctorReport(true, ["Legacy topology stamp found. Use a fresh volume."]);

            var genesis = await new CatalogGenesisStore(dataDirectory).ReadAsync(cancellationToken).ConfigureAwait(false);
            var joined = await new CatalogJoinStore(dataDirectory, true).ReadReceiptAsync(cancellationToken).ConfigureAwait(false);
            var manifest = genesis?.Manifest ?? joined?.Manifest;
            if (manifest == null || (genesis != null && Path.Exists(Path.Join(dataDirectory, CatalogJoinStore.RequestName))))
                return new ReplicaDoctorReport(true, ["Catalog identity missing, conflicting or join incomplete."]);

            var node = genesis?.LocalNodeId ?? joined!.Admission.Node.NodeId;
            var incompatible = manifest.Version != GenesisManifest.RangeVersion || cluster != manifest.ClusterId ||
                               !string.Equals(node, options.NodeId, StringComparison.Ordinal) || manifest.DataReplicaCount != options.ReplicaCount ||
                               (!string.Equals(options.ClusterId, "cluster", StringComparison.Ordinal) &&
                                (!Guid.TryParse(options.ClusterId, out var configured) || configured != manifest.ClusterId));
            if (incompatible)
                return new ReplicaDoctorReport(true, ["Catalog identity does not match the volume, configured node, cluster or replica count."]);

            var main = await new CatalogCheckpointStore(dataDirectory, rangeFormat: true).ReadAsync(cancellationToken).ConfigureAwait(false);
            var learner = await new CatalogCheckpointStore(dataDirectory, CatalogCheckpointStore.LearnerName, true).ReadAsync(cancellationToken).ConfigureAwait(false);
            return await InspectCatalogAsync(options, dataDirectory, manifest, joined, Latest(main, learner), cancellationToken).ConfigureAwait(false);
        }
        catch (InvalidDataException ex)
        {
            return new ReplicaDoctorReport(true, [$"Catalog UNREADABLE: {ex.Message}"]);
        }
    }

    private static async Task<ReplicaDoctorReport> InspectCatalogAsync(
        SquirixServerOptions options,
        string dataDirectory,
        GenesisManifest manifest,
        CatalogJoinReceipt? joined,
        CatalogCheckpoint? current,
        CancellationToken cancellationToken)
    {
        var node = options.NodeId;
        var digest = CatalogGenesisStore.ComputeDigest(manifest);
        if (options.Genesis != null || options.GenesisManifestPath != null)
        {
            var root = options.SettingsFilePath is { } settings ? Path.GetDirectoryName(settings)! : Directory.GetCurrentDirectory();
            var supplied = options.Genesis is { } genesis
                ? Clustering.Genesis.Build(genesis)
                : await CatalogGenesisStore.ReadExplicitManifestAsync(Path.GetFullPath(options.GenesisManifestPath!, root), cancellationToken).ConfigureAwait(false);
            if (!string.Equals(digest, CatalogGenesisStore.ComputeDigest(supplied.ResolveBootstrap(manifest)), StringComparison.Ordinal))
                return new ReplicaDoctorReport(true, ["Genesis manifest differs from the durable identity."]);
        }

        if (current == null)
            return new ReplicaDoctorReport(true, ["Catalog has no committed checkpoint."]);

        if (current.Membership is not { } members || current.ClusterId != manifest.ClusterId ||
            (joined == null ? members.FindGenesisAdmission(manifest.RequireMember(node)) == null : !members.Admissions.Contains(joined.Admission)))
            return new ReplicaDoctorReport(true, ["Checkpoint does not contain the durable member identity."]);

        manifest.ValidateMembers(members);
        RangeGroupAdmission.RequireAgreement(manifest, current);
        var groups = LocalGroups(current, manifest, node);
        var lines = new List<string>
        {
            $"catalog: {manifest.ClusterId:D} revision {current.Revision.ToString(CultureInfo.InvariantCulture)}",
            $"genesis fingerprint: {digest}",
        };
        var mismatch = ReplicaDoctorReportBuilder.AppendGroupLines(
            dataDirectory,
            groups,
            Convert.FromHexString(digest),
            SquirixServerOptions.BuildTopology(options).ConfigurationGeneration,
            lines,
            cancellationToken);
        return new ReplicaDoctorReport(mismatch, lines);
    }

    private static ReplicaDoctorReport InspectUnmarked(SquirixServerOptions options, string directory)
    {
        if (LegacyVolume.HasStamp(directory))
            return new ReplicaDoctorReport(true, ["Legacy topology stamp found. Use a fresh volume."]);

        if (options.UsesClusterCatalog && Directory.Exists(directory))
        {
            if (LegacyVolume.HasDurableCacheJournalState(directory))
                return new ReplicaDoctorReport(true, ["Standalone journal cannot be opened as a cluster."]);

            using var entries = Directory.EnumerateFileSystemEntries(directory).GetEnumerator();
            if (entries.MoveNext())
                return new ReplicaDoctorReport(true, ["Missing range cluster descriptor. Use a compatible cluster volume."]);
        }

        foreach (var name in new[]
                 {
                     GroupStoragePaths.RootSegment, CatalogGenesisStore.GenesisName,
                     CatalogJoinStore.RequestName, CatalogJoinStore.ReceiptName, CatalogCheckpointStore.FirstName, CatalogCheckpointStore.SecondName,
                     CatalogCheckpointStore.LearnerName + ".0", CatalogCheckpointStore.LearnerName + ".1",
                 })
        {
            if (Path.Exists(Path.Join(directory, name)))
                return new ReplicaDoctorReport(true, ["Cluster state without a range descriptor cannot be opened as Standalone."]);
        }

        return new ReplicaDoctorReport(false, ["Replication: not activated"]);
    }

    private static CatalogCheckpoint? Latest(CatalogCheckpoint? main, CatalogCheckpoint? learner)
    {
        if (main == null || learner == null)
            return main ?? learner;

        if (main.Revision == learner.Revision)
        {
            return !CatalogCheckpointStore.Pack(main).AsSpan().SequenceEqual(CatalogCheckpointStore.Pack(learner))
                ? throw new InvalidDataException("Conflicting local catalog checkpoints.")
                : main;
        }

        var (earlier, latest) = main.Revision < learner.Revision ? (main, learner) : (learner, main);
        earlier.ValidateSuccessor(latest);
        return latest;
    }

    private static List<string> LocalGroups(CatalogCheckpoint current, GenesisManifest manifest, string node)
    {
        var groups = new List<string>();
        if ((current.MetadataVoting?.CanVote(node) ?? manifest.IsVoter(node)) || string.Equals(
                CatalogMetadataLearners.Pending(current.MetadataLearners)?.Plan.CandidateNodeId,
                node,
                StringComparison.Ordinal))
            groups.Add(CatalogLogCommand.GroupId);

        if (current.Groups is { } directory)
        {
            foreach (var placement in directory.Placements)
            {
                if (placement.IsAssigned(node) && !RangeGroupLifecycle.IsRetired(current, placement.Plan.GroupId))
                    groups.Add(placement.StorageId);
            }
        }

        groups.Sort(StringComparer.Ordinal);
        return groups;
    }
}
