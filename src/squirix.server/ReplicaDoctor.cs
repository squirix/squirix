using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;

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
            if (await new ActivatedTopologyStampStore(dataDirectory).ReadAsync(cancellationToken).ConfigureAwait(false) != null)
                return new ReplicaDoctorReport(true, ["Legacy topology stamp found. Use a fresh volume."]);

            var genesis = await new CatalogGenesisStore(dataDirectory).ReadAsync(cancellationToken).ConfigureAwait(false);
            var joined = await new CatalogJoinStore(dataDirectory).ReadReceiptAsync(cancellationToken).ConfigureAwait(false);
            var main = await new CatalogCheckpointStore(dataDirectory).ReadAsync(cancellationToken).ConfigureAwait(false);
            var learner = await new CatalogCheckpointStore(dataDirectory, CatalogCheckpointStore.LearnerName).ReadAsync(cancellationToken).ConfigureAwait(false);
            var manifest = genesis?.Manifest ?? joined?.Manifest;
            if (manifest == null)
            {
                var incomplete = main != null || learner != null || File.Exists(Path.Join(dataDirectory, CatalogJoinStore.RequestName));
                if (incomplete)
                    return new ReplicaDoctorReport(true, ["Catalog identity missing or join incomplete."]);

                var incompatibleJournal = options.UsesClusterCatalog && ActivatedTopologyStampStore.HasDurableCacheJournalState(dataDirectory);
                return incompatibleJournal
                    ? new ReplicaDoctorReport(true, ["Standalone journal cannot be opened as a cluster."])
                    : new ReplicaDoctorReport(false, ["Replication: not activated"]);
            }

            var node = genesis?.LocalNodeId ?? joined!.Admission.Node.NodeId;
            var incompatible = !options.UsesClusterCatalog || (genesis != null && joined != null) ||
                !string.Equals(node, options.NodeId, StringComparison.Ordinal) || manifest.DataReplicaCount != options.ReplicaCount ||
                (!string.Equals(options.ClusterId, "cluster", StringComparison.Ordinal) &&
                 (!Guid.TryParse(options.ClusterId, out var configured) || configured != manifest.ClusterId));
            return incompatible
                ? new ReplicaDoctorReport(true, ["Catalog identity does not match the configured node, cluster or replica count."])
                : await InspectCatalogAsync(options, dataDirectory, manifest, joined, Latest(main, learner), cancellationToken).ConfigureAwait(false);
        }
        catch (InvalidDataException ex)
        {
            return new ReplicaDoctorReport(true, [$"Catalog UNREADABLE: {ex.Message}"]);
        }
    }

    private static async Task<ReplicaDoctorReport> InspectCatalogAsync(
        SquirixServerOptions options, string dataDirectory, GenesisManifest manifest, CatalogJoinReceipt? joined, CatalogCheckpoint? current, CancellationToken cancellationToken)
    {
        var node = options.NodeId;
        var digest = CatalogGenesisStore.ComputeDigest(manifest);
        if (options.GenesisManifestPath is { } path)
        {
            var root = options.SettingsFilePath is { } settings ? Path.GetDirectoryName(settings)! : Directory.GetCurrentDirectory();
            var supplied = await CatalogGenesisStore.ReadExplicitManifestAsync(Path.GetFullPath(path, root), cancellationToken).ConfigureAwait(false);
            if (!string.Equals(digest, CatalogGenesisStore.ComputeDigest(supplied.Canonicalize()), StringComparison.Ordinal))
                return new ReplicaDoctorReport(true, ["Genesis manifest differs from the durable identity."]);
        }

        if (current == null)
            return new ReplicaDoctorReport(true, ["Catalog has no committed checkpoint."]);

        if (current.Membership is not { } members || current.ClusterId != manifest.ClusterId ||
            (joined == null ? members.FindGenesisAdmission(manifest.RequireMember(node)) == null : !members.Admissions.Contains(joined.Admission)))
            return new ReplicaDoctorReport(true, ["Checkpoint does not contain the durable member identity."]);

        manifest.ValidateMembers(members);
        var groups = LocalGroups(current, manifest, node);
        var lines = new List<string>
        {
            $"catalog: {manifest.ClusterId:D} revision {current.Revision.ToString(CultureInfo.InvariantCulture)}",
            $"genesis fingerprint: {digest}",
        };
        var mismatch = ReplicaDoctorReportBuilder.AppendGroupLines(
            dataDirectory, groups, Convert.FromHexString(digest), SquirixServerOptions.BuildTopology(options).ConfigurationGeneration, lines, cancellationToken);
        return new ReplicaDoctorReport(mismatch, lines);
    }

    private static CatalogCheckpoint? Latest(CatalogCheckpoint? main, CatalogCheckpoint? learner)
    {
        if (main == null || learner == null)
            return main ?? learner;

        var conflict = main.ClusterId != learner.ClusterId || (main.Revision == learner.Revision &&
            !CatalogCheckpointStore.Pack(main).AsSpan().SequenceEqual(CatalogCheckpointStore.Pack(learner)));
        var latest = main.Revision >= learner.Revision ? main : learner;
        return conflict ? throw new InvalidDataException("Conflicting local catalog checkpoints.") : latest;
    }

    private static List<string> LocalGroups(CatalogCheckpoint current, GenesisManifest manifest, string node)
    {
        var groups = new List<string>();
        if ((current.MetadataVoting?.CanVote(node) ?? manifest.IsVoter(node)) ||
            string.Equals(CatalogMetadataLearners.Pending(current.MetadataLearners)?.Plan.CandidateNodeId, node, StringComparison.Ordinal))
            groups.Add(CatalogLogCommand.GroupId);

        if (current.Groups is { } directory)
        {
            foreach (var placement in directory.Placements)
            {
                if (placement.IsAssigned(node))
                    groups.Add(placement.StorageId);
            }
        }

        groups.Sort(StringComparer.Ordinal);
        return groups;
    }
}
