using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Observability;

/// <summary>Verifies the read-only catalog doctor against durable identities and group metadata.</summary>
public sealed class DoctorReplicaStatusTests : ServerUnitTestBase
{
    /// <summary>A standalone directory has no implicit replica group.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task StandaloneDoesNotActivate(CancellationToken token)
    {
        using var dir = new TempDirectory("doctor-standalone");
        var report = await ReplicaDoctor.BuildReportAsync(new SquirixServerOptions(), dir, token);
        _ = await Assert.That(report.HasMismatch).IsFalse();
        _ = await Assert.That(Directory.GetFiles(dir)).IsEmpty();
    }

    /// <summary>Bootstrap and data groups are identified by their actual catalog IDs.</summary>
    /// <param name="fault">The fault introduced after bootstrapping.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments("none")]
    [Arguments("wrong-node")]
    [Arguments("wrong-cluster")]
    [Arguments("wrong-factor")]
    [Arguments("fingerprint")]
    [Arguments("generation")]
    [Arguments("swapped")]
    [Arguments("corrupt")]
    [Arguments("missing")]
    [Arguments("standalone")]
    [Arguments("learner")]
    [Arguments("conflicting-learner")]
    [Arguments("foreign-budget")]
    [Arguments("foreign-descriptor")]
    [Arguments("unknown-format")]
    [Arguments("unknown-checkpoint")]
    [Arguments("missing-descriptor")]
    public async Task ReadsAssignedGroups(string fault, CancellationToken token)
    {
        using var dir = new TempDirectory("doctor-catalog");
        var manifest = Manifest();
        using var volume = await RangeVolume.OpenAsync(dir, manifest.ClusterId, token);
        var data = volume.DataDirectory;
        var file = await new CatalogGenesisStore(data).AuthorizeAsync("n1", manifest, token);
        var members = CatalogMembership.Bootstrap(manifest, 1);
        var plan = RangeGroupAdmission.Initial(manifest)[0];
        var groups = new CatalogGroupDirectory([new CatalogGroupPlacement(plan, 2, null, 0)], members, 2);
        var view = new CatalogCheckpoint(manifest.ClusterId, 2, members) { Groups = groups, Ranges = Ranges(manifest) };
        var store = new CatalogCheckpointStore(data, rangeFormat: true);
        if (string.Equals(fault, "foreign-budget", StringComparison.Ordinal))
            view = view with { Ranges = Ranges(manifest, manifest.PlacementBudget! with { GroupLimit = 255 }) };
        if (string.Equals(fault, "conflicting-learner", StringComparison.Ordinal))
        {
            await new CatalogCheckpointStore(data, CatalogCheckpointStore.LearnerName, true)
                .WriteAsync(view with { Groups = null }, token);
        }

        if (string.Equals(fault, "learner", StringComparison.Ordinal))
        {
            await store.WriteAsync(view with { Revision = 1, Groups = null }, token);
            store = new CatalogCheckpointStore(data, CatalogCheckpointStore.LearnerName, true);
        }

        await store.WriteAsync(view, token);
        var digest = Convert.FromHexString(file.Digest);
        await WriteGroupMetadataAsync(data, CatalogLogCommand.GroupId, digest, 1, token);
        if (string.Equals(fault, "fingerprint", StringComparison.Ordinal))
            digest[0] ^= 1;
        if (!string.Equals(fault, "missing", StringComparison.Ordinal))
            await WriteGroupMetadataAsync(data, plan.StorageId, digest, string.Equals(fault, "generation", StringComparison.Ordinal) ? 2UL : 1UL, token);

        var path = GroupStoragePaths.GetMetadataPath(data, plan.StorageId);
        await DamageMetadataAsync(path, data, fault, token);

        volume.Dispose();
        await DamageVolumeAsync(dir, data, fault, manifest, view, token);

        var options = Options(fault, manifest);
        var before = await SnapshotAsync(dir, token);
        var report = await ReplicaDoctor.BuildReportAsync(options, dir, token);
        _ = await Assert.That(await SnapshotAsync(dir, token)).IsEqualTo(before);
        _ = await Assert.That(report.HasMismatch).IsEqualTo(fault is not ("none" or "learner"));
        if (!report.HasMismatch)
        {
            var text = string.Join('\n', report.Lines);
            _ = await Assert.That(text).Contains($"group '{plan.StorageId}': term 9 commit 10 applied 7 apply-lag 3", StringComparison.Ordinal);
            _ = await Assert.That(text).Contains("group 'cluster-catalog'", StringComparison.Ordinal);
            _ = await Assert.That(text).DoesNotContain("group 'n1'", StringComparison.Ordinal);
        }

        await AssertMetadataAsync(path, fault, token);
    }

    /// <summary>A joined node checks only groups assigned to it by the current catalog.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task JoinedNodeUsesCurrentAssignments(CancellationToken token)
    {
        using var dir = new TempDirectory("doctor-joined");
        var manifest = Manifest();
        using var volume = await RangeVolume.OpenAsync(dir, manifest.ClusterId, token);
        var store = new CatalogJoinStore(volume.DataDirectory, true);
        var request = await store.PrepareAsync(manifest.ClusterId, Node("n4") with { Incarnation = Guid.Empty }, token, 3);
        var (members, admission) = CatalogMembership.Bootstrap(manifest, 1).ApplyAdmission(request, "n4", 2);
        var local = RangeGroupAllocation.CreateOnline(manifest.ClusterId, Guid.NewGuid(), "n4", ["n2", "n3", "n4"]);
        var other = RangeGroupAdmission.Initial(manifest)[0];
        var groups = new CatalogGroupDirectory([new CatalogGroupPlacement(other, 4, null, 0), new CatalogGroupPlacement(local, 5, null, 0)], members, 5);
        var budget = manifest.PlacementBudget!;
        var extended = budget with { Hosts = budget.Hosts.Add(Host(request.Node) with { EnrolledAt = 3, Foreground = new RangeForegroundBudget(100, 0, 100, 10) }) };
        var checkpoint = new CatalogCheckpoint(manifest.ClusterId, 5, members) { Groups = groups, Ranges = Ranges(manifest, extended) };
        _ = await store.CompleteAsync(
            new CatalogJoinReply(CatalogJoinStatus.Accepted, admission, manifest, CatalogCheckpointStore.Pack(checkpoint))
            {
                Agreement = request.Agreement,
            },
            token);
        await WriteGroupMetadataAsync(volume.DataDirectory, local.StorageId, Convert.FromHexString(CatalogGenesisStore.ComputeDigest(manifest)), 1, token);

        var options = Options("none", manifest);
        options.NodeId = "n4";
        var report = await ReplicaDoctor.BuildReportAsync(options, dir, token);
        var text = string.Join('\n', report.Lines);
        _ = await Assert.That(report.HasMismatch).IsFalse();
        _ = await Assert.That(text).Contains(local.StorageId, StringComparison.Ordinal);
        _ = await Assert.That(text).DoesNotContain(other.StorageId, StringComparison.Ordinal);
        _ = await Assert.That(text).DoesNotContain(CatalogLogCommand.GroupId, StringComparison.Ordinal);

        File.Delete(Path.Join(volume.DataDirectory, CatalogJoinStore.RequestName));
        _ = await Assert.That((await ReplicaDoctor.BuildReportAsync(options, dir, token)).HasMismatch).IsTrue();
    }

    /// <summary>A legacy stamp always prevents a clean diagnosis.</summary>
    /// <param name="corrupt">Whether to damage the stamp.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task RejectsLegacyStamp(bool corrupt, CancellationToken token)
    {
        using var dir = new TempDirectory("doctor-legacy");
        var store = new ActivatedTopologyStampStore(dir);
        await store.PublishAsync(new ActivatedTopologyStamp { Generation = 5, Fingerprint = new byte[32], ReplicaCount = 3 }, token);
        if (corrupt)
            await File.WriteAllBytesAsync(store.StampPath, [1], token);

        var before = await SnapshotAsync(dir, token);
        var report = await ReplicaDoctor.BuildReportAsync(new SquirixServerOptions(), dir, token);
        _ = await Assert.That(report.HasMismatch).IsTrue();
        _ = await Assert.That((await ReplicaDoctor.BuildReportAsync(Options("none", Manifest()), dir, token)).HasMismatch).IsTrue();
        _ = await Assert.That(await SnapshotAsync(dir, token)).IsEqualTo(before);
    }

    /// <summary>A root-level catalog is never a range volume, even with compatible genesis bytes.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RejectsUnmarkedCatalogWithoutWrites(CancellationToken token)
    {
        using var root = new TempDirectory("doctor-unmarked");
        var manifest = Manifest();
        _ = await new CatalogGenesisStore(root).AuthorizeAsync("n1", manifest, token);
        var before = await SnapshotAsync(root, token);
        _ = await Assert.That((await ReplicaDoctor.BuildReportAsync(Options("none", manifest), root, token)).HasMismatch).IsTrue();
        _ = await Assert.That((await ReplicaDoctor.BuildReportAsync(new SquirixServerOptions(), root, token)).HasMismatch).IsTrue();
        _ = await Assert.That(await SnapshotAsync(root, token)).IsEqualTo(before);
    }

    private static async Task DamageMetadataAsync(string path, string data, string fault, CancellationToken token)
    {
        if (string.Equals(fault, "swapped", StringComparison.Ordinal))
            File.Copy(GroupStoragePaths.GetMetadataPath(data, CatalogLogCommand.GroupId), path, true);
        if (string.Equals(fault, "corrupt", StringComparison.Ordinal))
            await File.WriteAllBytesAsync(path, [0, 1], token);
    }

    private static async Task AssertMetadataAsync(string path, string fault, CancellationToken token)
    {
        if (string.Equals(fault, "missing", StringComparison.Ordinal))
            _ = await Assert.That(File.Exists(path)).IsFalse();
        if (string.Equals(fault, "corrupt", StringComparison.Ordinal))
        {
            var bytes = await File.ReadAllBytesAsync(path, token);
            _ = await Assert.That(bytes.AsSpan().SequenceEqual(new byte[] { 0, 1 })).IsTrue();
        }
    }

    private static async Task DamageVolumeAsync(string dir, string data, string fault, GenesisManifest manifest, CatalogCheckpoint view, CancellationToken token)
    {
        var marker = Path.Join(dir, RangeVolume.DescriptorName);
        if (string.Equals(fault, "missing-descriptor", StringComparison.Ordinal))
            File.Delete(marker);
        if (string.Equals(fault, "foreign-descriptor", StringComparison.Ordinal))
            await File.WriteAllBytesAsync(marker, RangeVolume.Agreement(Guid.NewGuid()), token);
        if (string.Equals(fault, "unknown-format", StringComparison.Ordinal))
        {
            var descriptor = RangeVolume.Agreement(manifest.ClusterId);
            descriptor[4] = byte.MaxValue;
            await File.WriteAllBytesAsync(marker, descriptor, token);
        }

        if (string.Equals(fault, "unknown-checkpoint", StringComparison.Ordinal))
        {
            var bytes = CatalogCheckpointStore.Pack(view);
            bytes[4] = byte.MaxValue;
            await File.WriteAllBytesAsync(Path.Join(data, CatalogCheckpointStore.FirstName), bytes, token);
        }
    }

    private static async Task<string> SnapshotAsync(string directory, CancellationToken token)
    {
        var entries = Directory.GetFileSystemEntries(directory, "*", SearchOption.AllDirectories);
        Array.Sort(entries, StringComparer.Ordinal);
        var contents = new System.Text.StringBuilder();
        foreach (var entry in entries)
        {
            _ = contents.Append(entry).Append(':');
            if (File.Exists(entry))
                _ = contents.Append(Convert.ToHexString(await File.ReadAllBytesAsync(entry, token)));
            _ = contents.AppendLine();
        }

        return contents.ToString();
    }

    private static GenesisManifest Manifest()
    {
        var nodes = new[] { Node("n1"), Node("n2"), Node("n3") };
        return new GenesisManifest(GenesisManifest.RangeVersion, Guid.NewGuid(), [.. nodes])
        {
            InitialGroups = 1,
            PlacementBudget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host(nodes[0]), Host(nodes[1]), Host(nodes[2])]),
        }.Canonicalize();
    }

    private static RangePlacementBudgetHost Host(CatalogNodeIdentity node) =>
        new(
            node.NodeId,
            node.Incarnation,
            node.NodeId,
            node.NodeId,
            true,
            64,
            32,
            new RangePlacementResources(100, 100, 100, 100, 100),
            default,
            new RangePlacementResources(1, 1, 1, 1, 1));

    private static RangeCatalogState Ranges(GenesisManifest manifest, RangePlacementBudget? budget = null) =>
        new(0, [], new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])
        {
            Budget = budget ?? manifest.PlacementBudget,
            NamespaceQuota = RangeNamespaceQuota.From(manifest),
        });

    private static SquirixServerOptions Options(string fault, GenesisManifest manifest)
    {
        var options = new SquirixServerOptions
        {
            ClusterId = string.Equals(fault, "wrong-cluster", StringComparison.Ordinal) ? Guid.NewGuid().ToString("D") : manifest.ClusterId.ToString("D"),
            NodeId = string.Equals(fault, "wrong-node", StringComparison.Ordinal) ? "n2" : "n1",
            ReplicaCount = string.Equals(fault, "wrong-factor", StringComparison.Ordinal) ? 5 : 3,
            PersistenceEnabled = true,
            ReplicationEnabled = true,
            QuorumReadsEnabled = true,
            AutomaticFailoverEnabled = true,
        };
        return string.Equals(fault, "standalone", StringComparison.Ordinal) ? new SquirixServerOptions() : options;
    }

    private static CatalogNodeIdentity Node(string id) =>
        new(id, Guid.NewGuid(), new Uri($"https://{id}:5001"), new Uri($"https://{id}:6001"), new Uri($"rediss://{id}:7001"));

    private static Task WriteGroupMetadataAsync(string dir, string groupId, ReadOnlyMemory<byte> fingerprint, ulong generation, CancellationToken cancellationToken)
    {
        var meta = new GroupLogMetadata(groupId, fingerprint, generation, 9, string.Empty, 10, 7, GroupMemberState.Complete, false);
        _ = Directory.CreateDirectory(GroupStoragePaths.GetGroupDirectory(dir, groupId));
        return GroupMetadataFile.WriteAsync(GroupStoragePaths.GetMetadataPath(dir, groupId), in meta, cancellationToken);
    }
}
