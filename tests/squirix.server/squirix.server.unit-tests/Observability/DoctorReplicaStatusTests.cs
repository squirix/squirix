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
    public async Task ReadsAssignedGroups(string fault, CancellationToken token)
    {
        using var dir = new TempDirectory("doctor-catalog");
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Guid.NewGuid(), [Node("n1"), Node("n2"), Node("n3")]);
        var file = await new CatalogGenesisStore(dir).AuthorizeAsync("n1", manifest, token);
        var members = CatalogMembership.Bootstrap(manifest, 1);
        var plan = CatalogInitialPlacement.CreatePlans(manifest)[0];
        var groups = new CatalogGroupDirectory([new CatalogGroupPlacement(plan, 2, null, 0)], members, 2);
        var view = new CatalogCheckpoint(manifest.ClusterId, 2, null, members) { Groups = groups };
        var store = new CatalogCheckpointStore(dir);
        if (string.Equals(fault, "learner", StringComparison.Ordinal))
        {
            await store.WriteAsync(new CatalogCheckpoint(manifest.ClusterId, 1, null, members), token);
            store = new CatalogCheckpointStore(dir, CatalogCheckpointStore.LearnerName);
        }

        await store.WriteAsync(view, token);
        var digest = Convert.FromHexString(file.Digest);
        await WriteGroupMetadataAsync(dir, CatalogLogCommand.GroupId, digest, 1, token);
        if (string.Equals(fault, "fingerprint", StringComparison.Ordinal))
            digest[0] ^= 1;
        if (!string.Equals(fault, "missing", StringComparison.Ordinal))
            await WriteGroupMetadataAsync(dir, plan.StorageId, digest, string.Equals(fault, "generation", StringComparison.Ordinal) ? 2UL : 1UL, token);

        var path = GroupStoragePaths.GetMetadataPath(dir, plan.StorageId);
        if (string.Equals(fault, "swapped", StringComparison.Ordinal))
            File.Copy(GroupStoragePaths.GetMetadataPath(dir, CatalogLogCommand.GroupId), path, true);
        if (string.Equals(fault, "corrupt", StringComparison.Ordinal))
            await File.WriteAllBytesAsync(path, [0, 1], token);

        var options = Options(fault, manifest);
        var report = await ReplicaDoctor.BuildReportAsync(options, dir, token);
        _ = await Assert.That(report.HasMismatch).IsEqualTo(fault is not ("none" or "learner"));
        if (!report.HasMismatch)
        {
            var text = string.Join('\n', report.Lines);
            _ = await Assert.That(text).Contains($"group '{plan.StorageId}': term 9 commit 10 applied 7 apply-lag 3", StringComparison.Ordinal);
            _ = await Assert.That(text).Contains("group 'cluster-catalog'", StringComparison.Ordinal);
            _ = await Assert.That(text).DoesNotContain("group 'n1'", StringComparison.Ordinal);
        }

        if (string.Equals(fault, "missing", StringComparison.Ordinal))
            _ = await Assert.That(File.Exists(path)).IsFalse();
        if (string.Equals(fault, "corrupt", StringComparison.Ordinal))
        {
            var bytes = await File.ReadAllBytesAsync(path, token);
            _ = await Assert.That(bytes.AsSpan().SequenceEqual(new byte[] { 0, 1 })).IsTrue();
        }
    }

    /// <summary>A joined node checks only groups assigned to it by the current catalog.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task JoinedNodeUsesCurrentAssignments(CancellationToken token)
    {
        using var dir = new TempDirectory("doctor-joined");
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Guid.NewGuid(), [Node("n1"), Node("n2"), Node("n3")]);
        var store = new CatalogJoinStore(dir);
        var request = await store.PrepareAsync(manifest.ClusterId, Node("n4") with { Incarnation = Guid.Empty }, token);
        var (members, admission) = CatalogMembership.Bootstrap(manifest, 1).ApplyAdmission(request, "n4", 2);
        _ = await store.CompleteAsync(new CatalogJoinReply(CatalogJoinStatus.Accepted, admission, manifest), token);
        var local = CatalogInitialPlacement.CreatePlan(manifest.ClusterId, "n4", ["n2", "n3", "n4"]);
        var other = CatalogInitialPlacement.CreatePlans(manifest)[0];
        var groups = new CatalogGroupDirectory([new CatalogGroupPlacement(other, 3, null, 0), new CatalogGroupPlacement(local, 4, null, 0)], members, 4);
        await new CatalogCheckpointStore(dir).WriteAsync(new CatalogCheckpoint(manifest.ClusterId, 4, null, members) { Groups = groups }, token);
        await WriteGroupMetadataAsync(dir, local.StorageId, Convert.FromHexString(CatalogGenesisStore.ComputeDigest(manifest)), 1, token);

        var options = Options("none", manifest);
        options.NodeId = "n4";
        var report = await ReplicaDoctor.BuildReportAsync(options, dir, token);
        var text = string.Join('\n', report.Lines);
        _ = await Assert.That(report.HasMismatch).IsFalse();
        _ = await Assert.That(text).Contains(local.StorageId, StringComparison.Ordinal);
        _ = await Assert.That(text).DoesNotContain(other.StorageId, StringComparison.Ordinal);
        _ = await Assert.That(text).DoesNotContain(CatalogLogCommand.GroupId, StringComparison.Ordinal);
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

        var report = await ReplicaDoctor.BuildReportAsync(new SquirixServerOptions(), dir, token);
        _ = await Assert.That(report.HasMismatch).IsTrue();
    }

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
