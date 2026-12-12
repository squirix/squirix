using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Manifest;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises the durable outbound join identity across process-lifetime boundaries.</summary>
public sealed class CatalogJoinStoreTests
{
    /// <summary>The same pending request survives loss of the admission reply and is bound to the returned receipt.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RestoresExactRequestAndReceipt(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-join-recovery");
        var manifest = Manifest();
        var configured = Node("d", Guid.Empty);
        CatalogJoinRequest first;
        using (var held = DataDirectoryLock.Acquire(directory))
            first = await new CatalogJoinStore(directory).PrepareAsync(manifest.ClusterId, configured, token);

        var persisted = new CatalogJoinStore(directory);
        CatalogJoinReceipt completed;
        var reply = new CatalogJoinReply(CatalogJoinStatus.Accepted, new CatalogAdmission(first.Node, first.OperationId, 12), manifest);
        using (var held = DataDirectoryLock.Acquire(directory))
        {
            _ = await Assert.That(await persisted.ReadReceiptAsync(token)).IsNull();
            var retried = await persisted.PrepareAsync(manifest.ClusterId, configured, token);
            _ = await Assert.That(retried).IsEqualTo(first);
            completed = await persisted.CompleteAsync(reply, token);
        }

        using var recovered = DataDirectoryLock.Acquire(directory);
        var receipt = await new CatalogJoinStore(directory).ReadReceiptAsync(token);
        _ = await Assert.That(receipt!.Admission).IsEqualTo(completed.Admission);
        _ = await Assert.That(receipt.Digest).IsEqualTo(CatalogGenesisStore.ComputeDigest(manifest.Canonicalize()));
        _ = await Assert.That(receipt.Admission.Revision).IsEqualTo(12UL);
    }

    /// <summary>Conflicting cluster identities, attempts, addresses and incarnations do not change the volume.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task RefusesConflictingJoinIdentity(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-join-conflict");
        using var held = DataDirectoryLock.Acquire(directory);
        var store = new CatalogJoinStore(directory);
        var manifest = Manifest();
        var configured = Node("d", Guid.Empty);
        var pending = await store.PrepareAsync(manifest.ClusterId, configured, token);
        var receipt = new CatalogAdmission(pending.Node, pending.OperationId, 12);
        var reply = new CatalogJoinReply(CatalogJoinStatus.Accepted, receipt, manifest);
        var foreign = reply with { Manifest = manifest with { ClusterId = Id(11) } };

        await RejectAsync(store.PrepareAsync(Id(11), configured, token), token);
        await RejectAsync(store.PrepareAsync(manifest.ClusterId, Node("e", Guid.Empty), token), token);
        await RejectAsync(store.PrepareAsync(manifest.ClusterId, configured with { PeerAddress = new Uri("https://other.example:5100") }, token), token);
        await RejectAsync(store.CompleteAsync(foreign, token), token);
        await RejectAsync(new CatalogGenesisStore(directory).AuthorizeAsync("a", manifest, token), token);
        _ = await Assert.That(await store.ReadReceiptAsync(token)).IsNull();

        _ = await store.CompleteAsync(reply, token);
        await RejectAsync(store.CompleteAsync(reply with { Admission = receipt with { Revision = 13 } }, token), token);
        await RejectAsync(store.CompleteAsync(reply with { Admission = receipt with { Node = pending.Node with { Incarnation = Id(12) } } }, token), token);
        _ = await Assert.That((await store.ReadReceiptAsync(token))!.Admission).IsEqualTo(receipt);
        _ = await Assert.That(await store.PrepareAsync(manifest.ClusterId, configured, token)).IsEqualTo(pending);
    }

    /// <summary>A joined replica installs committed views durably, ignores reordered pushes, and rejects a corrupt newer view.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task CheckpointCannotRegressAfterRestart(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-joined-checkpoint");
        using var held = DataDirectoryLock.Acquire(directory);
        var manifest = Manifest().Canonicalize();
        var identityStore = new CatalogJoinStore(directory);
        var request = await identityStore.PrepareAsync(manifest.ClusterId, Node("d", Guid.Empty), token);
        var genesis = CatalogMembership.Bootstrap(manifest, 3);
        var (membership, receipt) = genesis.ApplyAdmission(request, request.Node.NodeId, 7);
        var reply = new CatalogJoinReply(CatalogJoinStatus.Accepted, receipt, manifest);
        var identity = await identityStore.CompleteAsync(reply, token);

        var first = new CatalogCheckpoint(manifest.ClusterId, 7, null, membership);
        var next = first with { Revision = 9 };
        var staleReply = reply with { Checkpoint = CatalogCheckpointStore.Pack(first) };
        var nextReply = reply with { Checkpoint = CatalogCheckpointStore.Pack(next) };
        var replica = new CatalogJoinedReplica(new CatalogCheckpointStore(directory), identity);
        await replica.InstallAsync(staleReply, token);
        await replica.InstallAsync(nextReply, token);

        var reopened = new CatalogJoinedReplica(new CatalogCheckpointStore(directory), identity);
        await reopened.RestoreAsync(token);
        await reopened.InstallAsync(staleReply, token);
        var corrupt = CatalogCheckpointStore.Pack(next with { Revision = 10 });
        corrupt[^1] ^= 1;
        await RejectAsync(reopened.InstallAsync(reply with { Checkpoint = corrupt }, token), token);
        _ = await Assert.That(reopened.Current!.Revision).IsEqualTo(9UL);
        _ = await Assert.That(reopened.Current.Membership!.FindReceipt(request, request.Node.NodeId)).IsEqualTo(receipt);
        _ = await Assert.That((await new CatalogCheckpointStore(directory).ReadAsync(token))!.Revision).IsEqualTo(9UL);
    }

    /// <summary>A joining volume keeps an observed metadata voter change across restart and newer replies.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task MirroredVoterChangeCannotDisappear(CancellationToken token)
    {
        using var directory = new TempDirectory("catalog-mirror-voter-change");
        using var held = DataDirectoryLock.Acquire(directory);
        var manifest = Manifest().Canonicalize();
        var identities = new CatalogJoinStore(directory);
        var request = await identities.PrepareAsync(manifest.ClusterId, Node("d", Guid.Empty), token);
        var (membership, admitted) = CatalogMembership.Bootstrap(manifest, 3).ApplyAdmission(request, request.Node.NodeId, 7);
        var reply = new CatalogJoinReply(CatalogJoinStatus.Accepted, admitted, manifest);
        var identity = await identities.CompleteAsync(reply, token);
        var store = new CatalogCheckpointStore(directory);
        var active = new CatalogMetadataVoting(8, 3, ["a", "b", "d"], new string('A', 64));
        var prior = new CatalogCheckpoint(manifest.ClusterId, 9, null, membership) { MetadataVoting = active };
        await new CatalogJoinedReplica(store, identity).InstallAsync(reply with { Checkpoint = CatalogCheckpointStore.Pack(prior) }, token);

        var restarted = new CatalogJoinedReplica(store, identity);
        await restarted.RestoreAsync(token);
        var lostVoting = CatalogCheckpointStore.Pack(prior with { Revision = 10, MetadataVoting = null });
        await RejectAsync(restarted.InstallAsync(reply with { Checkpoint = lostVoting }, token), token);

        _ = await Assert.That((await store.ReadAsync(token))!.Revision).IsEqualTo(9UL);
        _ = await Assert.That(restarted.Current!.MetadataVoting!.SameConfiguration(active)).IsTrue();
        await restarted.InstallAsync(reply with { Checkpoint = CatalogCheckpointStore.Pack(prior with { Revision = 11 }) }, token);
        _ = await Assert.That(restarted.Current.Revision).IsEqualTo(11UL);
        _ = await Assert.That(restarted.Current.MetadataVoting.SameConfiguration(active)).IsTrue();
    }

    /// <summary>A mirrored node reads from current metadata voters using their committed, admitted peer addresses.</summary>
    [Test]
    public async Task MirrorFollowsCommittedMetadataSeeds()
    {
        var manifest = Manifest().Canonicalize();
        var self = new CatalogJoinRequest(manifest.ClusterId, Id(21), CatalogMembership.AdmissionVersion, Node("d", Id(12)));
        var voter = new CatalogJoinRequest(manifest.ClusterId, Id(22), CatalogMembership.AdmissionVersion, Node("e", Id(13)));
        var (admitted, _) = CatalogMembership.Bootstrap(manifest, 3).ApplyAdmission(self, self.Node.NodeId, 7);
        var (members, _) = admitted.ApplyAdmission(voter, voter.Node.NodeId, 8);
        var checkpoint = new CatalogCheckpoint(manifest.ClusterId, 11, null, members);
        (string NodeId, Uri Address)[] seeds =
            [("a", manifest.Voters[0].PeerAddress), ("b", manifest.Voters[1].PeerAddress), ("c", manifest.Voters[2].PeerAddress)];
        var genesis = CatalogJoinedReplica.SynchronizationSeeds(seeds, checkpoint, self.Node.NodeId);
        _ = await Assert.That(genesis.Count).IsEqualTo(seeds.Length);
        _ = await Assert.That(genesis[2]).IsEqualTo(seeds[2]);

        var joint = new CatalogMetadataVoting(9, 3, ["a", "b", "c", "e"], new string('A', 64));
        var jointSeeds = CatalogJoinedReplica.SynchronizationSeeds(seeds, checkpoint with { MetadataVoting = joint }, self.Node.NodeId);
        _ = await Assert.That(jointSeeds.Count).IsEqualTo(4);
        _ = await Assert.That(jointSeeds[3]).IsEqualTo(("e", voter.Node.PeerAddress));

        var final = new CatalogMetadataVoting(10, 3, ["a", "b", "e"], new string('B', 64));
        var finalSeeds = CatalogJoinedReplica.SynchronizationSeeds(seeds, checkpoint with { MetadataVoting = final }, "a");
        _ = await Assert.That(finalSeeds.Count).IsEqualTo(2);
        _ = await Assert.That(finalSeeds[0]).IsEqualTo(("b", manifest.Voters[1].PeerAddress));
        _ = await Assert.That(finalSeeds[1]).IsEqualTo(("e", voter.Node.PeerAddress));
    }

    /// <summary>A new join attempt leaves no identity files in a legacy volume before a lock is taken.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task JoinRefusesLegacyVolumeBeforeLock(CancellationToken token)
    {
        using var directory = new TempDirectory("join-legacy-volume");
        var legacy = Path.Join(directory, Ledger.CurrentFileName);
        byte[] original = [13, 14, 15];
        await File.WriteAllBytesAsync(legacy, original, token);
        var validation = new CatalogJoinStore(directory).CheckFreshStartupAsync(token);
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(validation, TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(File.Exists(Path.Join(directory, DataDirectoryLock.LockFileName))).IsFalse();
        _ = await Assert.That(File.Exists(Path.Join(directory, CatalogJoinStore.RequestName))).IsFalse();
        var after = await File.ReadAllBytesAsync(legacy, token);
        _ = await Assert.That(after.AsSpan().SequenceEqual(original)).IsTrue();
    }

    private static async Task RejectAsync(Task attempt, CancellationToken token) =>
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(attempt, TimeSpan.FromSeconds(10), TimeProvider.System, token);

    private static GenesisManifest Manifest() => new(1, Id(10), [Node("a", Id(1)), Node("b", Id(2)), Node("c", Id(3))]);

    private static CatalogNodeIdentity Node(string node, Guid incarnation) => new(
        node,
        incarnation,
        new Uri($"https://{node}.example:5100"),
        new Uri($"https://{node}.example:6000"),
        new Uri($"rediss://{node}.example:7200"));

    private static Guid Id(int index) => new(index, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
