using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.Utils;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Starts real mTLS listeners for the metadata voters before any data groups exist.</summary>
[NotInParallel]
public sealed class CatalogElectionHostingTests : NodeIntegrationTestBase
{
    /// <summary>Two configured voters commit genesis, then a returning voter reloads it without the original manifest file.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DurableGenesisNeedsLiveMajority(CancellationToken cancellationToken)
    {
        ClusterNode[] nodes =
        [
            new("n1", GetNextHttpUri()),
            new("n2", GetNextHttpUri()),
            new("n3", GetNextHttpUri()),
            new("n4", GetNextHttpUri()),
        ];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var ownedIdentity = identity!;
        var applicant = Voter(peers[3], 4);
        var manifest = new GenesisManifest(1, Id(80), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        using var firstDirectory = new TempDirectory("catalog-host-first");
        using var secondDirectory = new TempDirectory("catalog-host-second");
        using var manifestDirectory = new TempDirectory("catalog-explicit-manifest");
        var path = Path.Join(manifestDirectory, "genesis.json");
        await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), cancellationToken);
        try
        {
            var durableRevision = await CommitGenesisAsync(ownedIdentity, nodes, peers, applicant, (firstDirectory, secondDirectory), path, cancellationToken);
            File.Delete(path);

            await using var resumed = await StartVoterAsync(ownedIdentity, (nodes[0], peers), null, firstDirectory, cancellationToken);
            var recovered = resumed.Services.Require<CatalogHostState>();
            _ = await Assert.That(recovered.Genesis!.Manifest.ClusterId).IsEqualTo(manifest.ClusterId);
            _ = await Assert.That(recovered.State!.Current!.Membership!.Revision).IsEqualTo(durableRevision);
            var registry = resumed.Services.Require<ReplicaGroupRegistry>();
            _ = await Assert.That(registry.TryGetLog(CatalogLogCommand.GroupId, out var metadata)).IsTrue();
            var status = await metadata!.GetStatusAsync(cancellationToken);
            var voting = status.VotingConfiguration;
            _ = await Assert.That(voting).IsNotNull();
            _ = await Assert.That((voting!.Index, voting.Term, voting.IsJoint)).IsEqualTo((1UL, 1UL, false));
            _ = await Assert.That(voting.Members.AsSpan().SequenceEqual([nodes[0].NodeId, nodes[1].NodeId, nodes[2].NodeId])).IsTrue();
            _ = await Assert.That(status.CommitIndex).IsGreaterThanOrEqualTo(voting.Index);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters, applicant);
        }
    }

    /// <summary>A fresh candidate uses another seed after failure and restores its committed view without voting in metadata.</summary>
    /// <param name="large">Whether the candidate installs a compacted group with more than 64 MiB of active data.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(170_000)]
    public async Task CandidateRecoversPromotedDataGroup(bool large, CancellationToken cancellationToken)
    {
        ClusterNode[] nodes =
        [
            new("n1", GetNextHttpUri()),
            new("n2", GetNextHttpUri()),
            new("n3", GetNextHttpUri()),
            new("n4", GetNextHttpUri()),
        ];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var ownedIdentity = identity!;
        var applicant = Voter(peers[3], 4);
        var manifest = new GenesisManifest(1, Id(81), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        using var firstDirectory = new TempDirectory("catalog-join-first");
        using var secondDirectory = new TempDirectory("catalog-join-second");
        using var candidateDirectory = new TempDirectory("catalog-running-candidate");
        using var manifestDirectory = new TempDirectory("catalog-join-configuration");
        var path = Path.Join(manifestDirectory, "genesis.json");
        await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), cancellationToken);
        try
        {
            (CatalogAdmission Admission, CatalogSlotRange Learner, int MovedSlot, Guid NewGroup, LargeReplicaImage? Image) admitted;
            await using (var first = await StartVoterAsync(ownedIdentity, (nodes[0], peers), path, firstDirectory, cancellationToken))
            await using (var second = await StartVoterAsync(ownedIdentity, (nodes[1], peers), path, secondDirectory, cancellationToken))
                admitted = await JoinCandidateAsync(ownedIdentity, (nodes[3], peers), (first, second), candidateDirectory, (manifest.ClusterId, large, applicant), cancellationToken);

            var groupId = admitted.Learner.GroupId.ToString("N");
            var image = admitted.Image == null ? null : await admitted.Image.ForRestartAsync(candidateDirectory, groupId, cancellationToken);
            await using var resumed = await StartVoterAsync(ownedIdentity, (nodes[3], peers), null, candidateDirectory, cancellationToken, (null, manifest.ClusterId));
            var recovered = resumed.Services.Require<CatalogHostState>();
            _ = await Assert.That(recovered.Current!.Membership!.Contains(nodes[3].NodeId)).IsTrue();
            _ = await Assert.That((await new CatalogJoinStore(candidateDirectory).ReadReceiptAsync(cancellationToken))!.Admission).IsEqualTo(admitted.Admission);
            _ = await Assert.That(resumed.Services.Require<ReplicaGroupRegistry>().TryGetLog(CatalogLogCommand.GroupId, out _)).IsFalse();
            _ = await Assert.That(recovered.Current.Slots!.Find(admitted.MovedSlot).GroupId).IsEqualTo(admitted.NewGroup);
            var range = admitted.Learner;
            _ = await Assert.That(recovered.Current.Groups!.FindPlacement(range.GroupId)!.Learner!.Proof).IsNotNull();
            var registry = resumed.Services.Require<ReplicaGroupRegistry>();
            await (Registry: registry, GroupId: groupId).WaitUntilAsync(
                static state => state.Registry.TryGetLog(state.GroupId, out _),
                cancellationToken);
            _ = await Assert.That(registry.TryGetLog(groupId, out var log)).IsTrue();
            await AssertCommittedVotingAsync(log!, nodes[3].NodeId, cancellationToken);
            var promotion = recovered.Current.Groups.FindPlacement(range.GroupId)!.Learner!.Promotion;
            var final = (await log!.GetStatusAsync(cancellationToken)).VotingConfiguration!;
            _ = await Assert.That((promotion!.ConfigurationIndex, promotion.ConfigurationTerm)).IsEqualTo((final.Index, final.Term));
            var key = KeyInRange(in range, "suffix");
            var local = resumed.Services.Require<OwnerCache>().Value;
            await (local, key).WaitUntilValueAsync(
                static async (state, token) =>
                    string.Equals(StoredValueProbe.Text((await state.local.GetEntryAsync(new CacheKey("default", state.key), token))?.Value), "catalog-ready", StringComparison.Ordinal),
                cancellationToken);
            if (image != null)
                await image.VerifyAsync(resumed, groupId, cancellationToken);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters, applicant);
        }
    }

    internal static bool IsNoLeader(ServerCallException exception) =>
        exception.StatusCode == FrameStatus.Unavailable &&
        string.Equals(exception.Message, ServerOpContract.NoLeaderAuthorityDetail, StringComparison.Ordinal);

    internal static async Task VerifyWriteAsync(CacheWireClient client, string key, CancellationToken cancellationToken)
    {
        await (Client: client, Request: CreateWrite(key)).WaitUntilValueAsync(
            static (state, token) => TryWriteAsync(state.Client, state.Request, token),
            cancellationToken);
        await VerifyReadAsync(client, key, cancellationToken);
    }

    internal static SetEntryAsyncRequest CreateWrite(string key) => new()
    {
        OperationId = RpcOperationIdentity.New(),
        CacheName = "default",
        Key = key,
        Entry = new NodeCacheEntry<object?> { Value = "catalog-ready", Version = 1 }.MapToWire(),
    };

    internal static Task<ServerApplication> StartVoterAsync(
        ClusterIdentity identity,
        (ClusterNode Node, ServerPeer[] Peers) members,
        string? path,
        string directory,
        CancellationToken cancellationToken,
        (SquirixServerJoinOptions? Settings, Guid Cluster)? joining = null,
        (Uri? Resp, SquirixServerMetadataReplacementOptions? Replacement, TimeProvider? Clock, Action<TestServiceCollection>? Services) configuration = default) =>
        VoterHost.StartDataVoterAsync(identity, (members.Node, members.Peers, 3), path, directory, cancellationToken, joining, (configuration.Resp, configuration.Replacement, configuration.Clock, configuration.Services, null));

    internal static CatalogNodeIdentity Voter(ServerPeer peer, int disk) =>
        new(peer.NodeId, Id(disk), peer.InterNodeUri!, peer.Uri, new UriBuilder("rediss", peer.Uri.Host, ListenPortPool.IntegrationTests.AllocatePort()).Uri);

    internal static string KeyInRange(in CatalogSlotRange range, string purpose)
    {
        for (var index = 0; index < RedisHashSlot.Count * 8; index++)
        {
            var key = $"{purpose}{{learner-{index}}}";
            var slot = RedisHashSlot.GetSlot(key);
            if (slot >= range.Start && slot < range.End)
                return key;
        }

        throw new InvalidOperationException("No generated test key was placed in the learner slot range.");
    }

    internal static async Task VerifyCatchUpBarrierAsync(
        (ServerApplication Source, ServerApplication Candidate) hosts, Guid groupId, IFollowerLog learner, CancellationToken token)
    {
        var source = hosts.Source.Services.Require<CatalogHostState>();
        var candidate = hosts.Candidate.Services.Require<CatalogHostState>();
        await (source, candidate, groupId).WaitUntilAsync(
            static state => state.source.Current?.Groups?.FindPlacement(state.groupId)?.Learner?.Proof != null &&
                            state.candidate.Current?.Groups?.FindPlacement(state.groupId)?.Learner?.Proof != null,
            TimeSpan.FromSeconds(15),
            TimeProvider.System,
            token);
        var verified = source.Current!.Groups!.FindPlacement(groupId)!.Learner!;
        _ = await Assert.That(candidate.Current!.Groups!.FindPlacement(groupId)!.Learner).IsEqualTo(verified);
        var status = await learner.GetStatusAsync(token);
        _ = await Assert.That(status.CommitIndex >= verified.Proof!.CommitIndex).IsTrue();
        _ = await Assert.That(verified.ProofRevision > verified.Revision).IsTrue();
    }

    internal static SquirixServerPeerOptions JoinSeed(ServerPeer peer) => new() { NodeId = peer.NodeId, Uri = peer.InterNodeUri! };

    internal static async Task WriteToLeaderAsync(
        (ServerApplication First, ServerApplication Second) hosts, (Uri First, Uri Second) native, string key, CancellationToken cancellationToken, SetEntryAsyncRequest? prepared = null)
    {
        var group = hosts.First.Services.Require<INodeLocator>().GetOwner("default", key);
        var first = hosts.First.Services.Require<IGroupLeaderTable>();
        var second = hosts.Second.Services.Require<IGroupLeaderTable>();
        await (First: first, Second: second, Group: group, Native: native, Request: prepared ?? CreateWrite(key)).WaitUntilValueAsync(
            static async (state, token) =>
            {
                var firstHasAuthority = state.First.HasLocalAuthority(state.Group, out _);
                if (!firstHasAuthority && !state.Second.HasLocalAuthority(state.Group, out _))
                    return false;

                using var channel = CreateBinaryChannel(firstHasAuthority ? state.Native.First : state.Native.Second);
                return await TryWriteAsync(new CacheWireClient(channel), state.Request, token);
            },
            cancellationToken);
        using var reader = CreateBinaryChannel(first.HasLocalAuthority(group, out _) ? native.First : native.Second);
        await VerifyReadAsync(new CacheWireClient(reader), key, cancellationToken);
    }

    private static async Task<(CatalogAdmission Admission, CatalogSlotRange Learner, int MovedSlot, Guid NewGroup, LargeReplicaImage? Image)> JoinCandidateAsync(
        ClusterIdentity identity, (ClusterNode Node, ServerPeer[] Peers) members, (ServerApplication First, ServerApplication Second) hosts, string directory, (Guid Cluster, bool Large, CatalogNodeIdentity Node) scenario, CancellationToken token)
    {
        var (cluster, large, node) = scenario;
        var seed = hosts.First.Services.Require<CatalogHostState>();
        await seed.WaitUntilAsync(static state => state.Current?.Slots != null, TimeSpan.FromSeconds(40), TimeProvider.System, token);
        var initial = seed.Current!;
        var learnerRange = initial.Slots!.Ranges[0];
        var moved = await Rebalance.PrepareMoveAsync(initial, members.Peers[3].NodeId, hosts, (members.Peers[0].Uri, members.Peers[1].Uri), token);
        var snapshotKey = KeyInRange(in learnerRange, "snapshot");
        await WriteToLeaderAsync(hosts, (members.Peers[0].Uri, members.Peers[1].Uri), snapshotKey, token);
        var image = large ? await LearnerImage.PrepareAsync(hosts, (members.Peers[0].Uri, members.Peers[1].Uri), (learnerRange, snapshotKey), token) : null;

        var settings = new SquirixServerJoinOptions
        {
            PeerAddress = node.PeerAddress,
            NativeAddress = node.NativeAddress,
            RespAddress = node.RespAddress,
            Seeds = [JoinSeed(members.Peers[2])],
        };
        var unavailable = StartVoterAsync(identity, members, null, directory, token, (settings, cluster));
        _ = await NodeAsyncAssert.ThrowsAsync<IOException>(unavailable, TimeSpan.FromSeconds(15), TimeProvider.System, token);
        _ = await Assert.That(File.Exists(Path.Join(directory, CatalogJoinStore.RequestName))).IsTrue();
        _ = await Assert.That(File.Exists(Path.Join(directory, CatalogJoinStore.ReceiptName))).IsFalse();
        var pendingOperation = await File.ReadAllBytesAsync(Path.Join(directory, CatalogJoinStore.RequestName), token);

        settings.Seeds = [JoinSeed(members.Peers[2]), JoinSeed(members.Peers[0]), JoinSeed(members.Peers[1])];
        await using var candidate = await StartVoterAsync(identity, members, null, directory, token, (settings, cluster));
        var catalog = candidate.Services.Require<CatalogHostState>();
        var groups = candidate.Services.Require<ReplicaGroupRegistry>();
        var groupId = CatalogInitialPlacement.GroupIdFor(cluster, node.NodeId).ToString("N");
        await (groups, groupId).WaitUntilValueAsync(
            static async (state, cancellationToken) =>
                state.groups.TryGetLog(state.groupId, out var log) &&
                await log.GetStatusAsync(cancellationToken) is { CurrentTerm: >= 2, CommitIndex: >= 2 },
            TimeSpan.FromSeconds(25),
            token);
        _ = await Assert.That(groups.TryGetLog(CatalogLogCommand.GroupId, out _)).IsFalse();
        await Rebalance.VerifyPublishedGroupAsync(catalog, node.NodeId, cluster, token);
        await Rebalance.VerifyAdmittedPeerDeniedAsync(candidate, hosts.First, moved.Move, cluster, token);
        using var channel = CreateBinaryChannel(members.Node.Uri);
        var client = new CacheWireClient(channel);
        await VerifyWriteAsync(client, "joining-entry-point{catalog}", token);
        await VerifyLearnerAsync((hosts.First, candidate), (learnerRange, snapshotKey, image), client, token);
        await Rebalance.VerifyAutomaticMoveAsync(catalog, moved, client, token);
        var receipt = await new CatalogJoinStore(directory).ReadReceiptAsync(token);
        var requestBytes = await File.ReadAllBytesAsync(Path.Join(directory, CatalogJoinStore.RequestName), token);
        _ = await Assert.That(requestBytes.AsSpan().SequenceEqual(pendingOperation)).IsTrue();
        return (receipt!.Admission, learnerRange, moved.Move.Slot, moved.Move.Target, image?.Image);
    }

    private static async Task VerifyLearnerAsync(
        (ServerApplication Source, ServerApplication Candidate) hosts, (CatalogSlotRange Range, string SnapshotKey, LearnerImage? Large) data, CacheWireClient client, CancellationToken token)
    {
        var registry = hosts.Candidate.Services.Require<ReplicaGroupRegistry>();
        var id = data.Range.GroupId.ToString("N");
        await (registry, id).WaitUntilValueAsync(
            static async (state, cancellationToken) =>
                state.registry.TryGetLog(state.id, out var learner) && learner is FollowerLog { SnapshotPath: not null } &&
                await learner.GetStatusAsync(cancellationToken) is { MemberState: GroupMemberState.Complete },
            TimeSpan.FromSeconds(30),
            token);

        _ = await Assert.That(registry.IsLearner(id)).IsTrue();
        _ = await Assert.That(registry.TryGetLog(id, out var installed)).IsTrue();
        var learner = installed!;
        var status = await learner.GetStatusAsync(token);
        var nodeId = hosts.Candidate.Services.Require<TopologyOptions>().NodeId;
        var local = hosts.Candidate.Services.Require<OwnerCache>().Value;
        _ = await Assert.That(StoredValueProbe.Text((await local.GetEntryAsync(new CacheKey("default", data.SnapshotKey), token))?.Value)).IsEqualTo("catalog-ready");
        if (data.Large != null)
            await data.Large.VerifyAsync(hosts.Candidate, id, learner, token);

        var suffixKey = KeyInRange(in data.Range, "suffix");
        await VerifyWriteAsync(client, suffixKey, token);
        await (learner, status.CommitIndex, local, suffixKey).WaitUntilValueAsync(
            static async (state, cancellationToken) =>
                (await state.learner.GetStatusAsync(cancellationToken)).CommitIndex > state.CommitIndex &&
                string.Equals(StoredValueProbe.Text((await state.local.GetEntryAsync(new CacheKey("default", state.suffixKey), cancellationToken))?.Value), "catalog-ready", StringComparison.Ordinal),
            token);

        await VerifyCatchUpBarrierAsync(hosts, data.Range.GroupId, learner, token);

        await (learner, nodeId).WaitUntilValueAsync(
            static async (state, cancellationToken) =>
            {
                var log = await state.learner.GetStatusAsync(cancellationToken);
                return log.VotingConfiguration is { IsJoint: false } final && final.Index <= log.CommitIndex &&
                       final.CanVote(state.nodeId) && !final.CanVote("n3");
            },
            TimeSpan.FromSeconds(25),
            token);

        await AssertCommittedVotingAsync(learner, nodeId, token);
        var catalog = hosts.Candidate.Services.Require<CatalogHostState>();
        await catalog.WaitUntilAsync(
            state => state.Current?.Groups?.FindPlacement(data.Range.GroupId)?.Learner?.Promotion != null,
            TimeSpan.FromSeconds(20),
            TimeProvider.System,
            token);
        var placement = catalog.Current!.Groups!.FindPlacement(data.Range.GroupId)!;
        _ = await Assert.That(placement.IsAssigned(nodeId)).IsTrue();
        _ = await Assert.That(placement.IsAssigned("n3")).IsFalse();
    }

    private static async Task AssertCommittedVotingAsync(IFollowerLog log, string node, CancellationToken token)
    {
        var status = await log.GetStatusAsync(token);
        var final = status.VotingConfiguration!;
        _ = await Assert.That(final.Index <= status.CommitIndex && !final.IsJoint).IsTrue();
        _ = await Assert.That(final.CanVote(node)).IsTrue();
        _ = await Assert.That(final.CanVote("n3")).IsFalse();
        var joint = await ReadPredecessorAsync(log, final.Index, token);
        _ = await Assert.That(joint!.IsJoint).IsTrue();
        _ = await Assert.That(joint.Voting.NewVoters).IsEqualTo(final.Voting.NewVoters);
        _ = await Assert.That(joint.CanVote("n3")).IsTrue();

        static async Task<ReplicaVotingRecord?> ReadPredecessorAsync(IFollowerLog log, ulong index, CancellationToken token)
        {
            while (--index > 0)
            {
                var read = await log.ReadEntriesAsync(index, 1, token);
                if (read.Entries.Count == 0)
                    return null;

                if (ReplicaVotingRecordCodec.TryDecode(read.Entries[0].PayloadSpan, out var voting))
                    return voting;
            }

            return null;
        }
    }

    private static async Task<ulong> CommitGenesisAsync(
        ClusterIdentity identity,
        ClusterNode[] nodes,
        ServerPeer[] peers,
        CatalogNodeIdentity applicant,
        (string First, string Second) directories,
        string path,
        CancellationToken cancellationToken)
    {
        await using var first = await StartVoterAsync(identity, (nodes[0], peers), path, directories.First, cancellationToken);
        var left = first.Services.Require<CatalogHostState>();
        _ = await Assert.That(left.State!.Current?.Membership).IsNull();
        _ = await Assert.That(first.Services.Require<ReplicaGroupRegistry>().GroupIds.Count).IsEqualTo(1);
        var checks = await first.Services.Require<ReadinessMonitor>().CheckAsync(cancellationToken);
        var catalogCheck = Array.Find(checks, static check => string.Equals(check.Name, "catalog_map", StringComparison.Ordinal));
        _ = await Assert.That(catalogCheck).IsEqualTo(("catalog_map", ReadinessResult.Unhealthy("The metadata group has not committed a serving slot map.")));

        await using var second = await StartVoterAsync(identity, (nodes[1], peers), path, directories.Second, cancellationToken);
        var right = second.Services.Require<CatalogHostState>();
        await (left, right).WaitUntilAsync(
            static pair => pair.left.State!.Current?.Membership != null && pair.right.State!.Current?.Membership != null,
            TimeSpan.FromSeconds(20),
            TimeProvider.System,
            cancellationToken);

        var membership = left.State.Current!.Membership!;
        _ = await Assert.That(membership.Admissions.Length).IsEqualTo(3);
        _ = await Assert.That(membership.Revision).IsEqualTo(right.State!.Current!.Membership!.Revision);
        _ = await Assert.That(left.Genesis!.Digest).IsEqualTo(right.Genesis!.Digest);
        await (left, right).WaitUntilAsync(
            static pair => pair.left.State!.Current?.Slots != null && pair.right.State!.Current?.Slots != null,
            TimeSpan.FromSeconds(40),
            TimeProvider.System,
            cancellationToken);

        var slots = left.State.Current.Slots!;
        _ = await Assert.That(slots.Revision).IsEqualTo(right.State.Current.Slots!.Revision);
        _ = await Assert.That(slots.Ranges.AsSpan().SequenceEqual(right.State.Current.Slots.Ranges.AsSpan())).IsTrue();
        _ = await Assert.That(slots.Ranges.Length).IsEqualTo(3);
        _ = await Assert.That(first.Services.Require<ReplicaGroupRegistry>().GroupIds.Count).IsEqualTo(4);
        await WriteToLeaderAsync((first, second), (nodes[0].Uri, nodes[1].Uri), "initial{catalog}", cancellationToken);
        await VerifyJoinAsync(identity, (first, second), peers, applicant, left.Genesis.Manifest.ClusterId, cancellationToken);
        await VerifyExpansionAsync((first, second), slots.Revision, cancellationToken);
        return left.State.Current.Membership!.Revision;
    }

    private static async ValueTask<bool> TryWriteAsync(CacheWireClient client, SetEntryAsyncRequest request, CancellationToken token)
    {
        try
        {
            _ = await client.SetEntryAsync(request, cancellationToken: token);
            return true;
        }
        catch (ServerCallException exception) when (IsNoLeader(exception))
        {
            return false;
        }
    }

    private static Task VerifyReadAsync(CacheWireClient client, string key, CancellationToken token, bool waitForCutover = false) =>
        (Client: client, Key: key, WaitForCutover: waitForCutover).WaitUntilValueAsync(
            static async (state, cancellationToken) =>
            {
                try
                {
                    var request = new GetValueAsyncRequest { CacheName = "default", Key = state.Key };
                    var response = await state.Client.GetValueAsync(request, cancellationToken: cancellationToken);
                    _ = await Assert.That(response.Found).IsTrue();
                    _ = await Assert.That(response.Value!.StringValue).IsEqualTo("catalog-ready");
                    return true;
                }
                catch (ServerCallException exception) when (IsNoLeader(exception) ||
                    (state.WaitForCutover && exception.StatusCode == FrameStatus.Unavailable &&
                     string.Equals(exception.Message, ServerOpContract.SlotTransferInProgressDetail, StringComparison.Ordinal)))
                {
                    return false;
                }
            },
            token);

    private static async Task VerifyJoinAsync(
        ClusterIdentity identity, (ServerApplication First, ServerApplication Second) hosts, ServerPeer[] peers, CatalogNodeIdentity applicant, Guid cluster, CancellationToken cancellationToken)
    {
        var candidate = peers[3];
        var (_, _, certificate) = await ClusterIdentity.ResolveForNodeAsync(identity, new TopologyOptions(peers) { NodeId = candidate.NodeId, Uri = candidate.Uri }, cancellationToken);
        using var material = certificate!;
        var verifier = new PeerHandshakeVerifier(material.PeerChains!, TimeProvider.System, NullLogger.Instance);
        var client = new CatalogSeedClient(material, TimeProvider.System);
        var first = hosts.First.Services.Require<IGroupLeaderTable>();
        var target = first.HasLocalAuthority(CatalogLogCommand.GroupId, out _) ? peers[0] : peers[1];
        var seed = (target.NodeId, target.InterNodeUri!);
        var alternate = target == peers[0] ? peers[1] : peers[0];
        var alternateCatalog = (target == peers[0] ? hosts.Second : hosts.First).Services.Require<CatalogHostState>();
        using var directory = new TempDirectory("catalog-candidate-identity");
        using var directoryLock = DataDirectoryLock.Acquire(directory);
        var store = new CatalogJoinStore(directory);
        var identityToJoin = applicant with { Incarnation = Guid.Empty };
        var request = await store.PrepareAsync(cluster, identityToJoin, cancellationToken);
        _ = await Assert.That(await CatalogPeerProbe.RespondsToPeerPingAsync(seed, material, verifier, cancellationToken)).IsFalse();

        await VerifyRefusedAsync(request with { Node = request.Node with { NodeId = "n5" } });
        await VerifyRefusedAsync(request with { ClusterId = Guid.NewGuid() });
        await VerifyRefusedAsync(request with { ProtocolVersion = CatalogMembership.AdmissionVersion + 1 });
        _ = await Assert.That(alternateCatalog.Current!.Membership!.Admissions.Length).IsEqualTo(3);

        var pending = await File.ReadAllBytesAsync(Path.Join(directory, CatalogJoinStore.RequestName), cancellationToken);
        await CatalogPeerProbe.DiscardAdmissionReplyAsync(seed, (material, verifier), request, ObserveAdmissionAsync, cancellationToken);
        _ = await Assert.That(File.Exists(Path.Join(directory, CatalogJoinStore.ReceiptName))).IsFalse();

        var persisted = await store.PrepareAsync(cluster, identityToJoin, cancellationToken);
        _ = await Assert.That(persisted).IsEqualTo(request);
        var repeated = await client.JoinAsync((alternate.NodeId, alternate.InterNodeUri!), persisted, cancellationToken);
        _ = await Assert.That(repeated.Status).IsEqualTo(CatalogJoinStatus.Accepted);
        _ = await Assert.That(repeated.Admission).IsEqualTo(alternateCatalog.Current.Membership.FindReceipt(request, candidate.NodeId));
        _ = await store.CompleteAsync(repeated, cancellationToken);
        var recovered = await new CatalogJoinStore(directory).ReadReceiptAsync(cancellationToken);
        _ = await Assert.That(recovered!.Admission).IsEqualTo(repeated.Admission);
        _ = await Assert.That((await File.ReadAllBytesAsync(Path.Join(directory, CatalogJoinStore.RequestName), cancellationToken)).AsSpan().SequenceEqual(pending)).IsTrue();
        await VerifyRefusedAsync(request with { OperationId = Guid.NewGuid(), Node = request.Node with { Incarnation = Guid.NewGuid() } });
        _ = await Assert.That(alternateCatalog.Current.Membership.Admissions.Length).IsEqualTo(4);
        _ = await Assert.That(await CatalogPeerProbe.RespondsToPeerPingAsync(seed, material, verifier, cancellationToken)).IsTrue();

        async Task ObserveAdmissionAsync(CancellationToken token)
        {
            await WriteToLeaderAsync(hosts, (peers[0].Uri, peers[1].Uri), "while-admitting{catalog}", token);
            await alternateCatalog.WaitUntilAsync(static catalog => catalog.Current?.Membership?.Contains("n4") == true, token);
        }

        async Task VerifyRefusedAsync(CatalogJoinRequest invalid)
        {
            var refused = await client.JoinAsync(seed, invalid, cancellationToken);
            _ = await Assert.That(refused.Status).IsEqualTo(CatalogJoinStatus.Rejected);
            _ = await Assert.That(refused.Admission).IsNull();
        }
    }

    private static async Task VerifyExpansionAsync(
        (ServerApplication First, ServerApplication Second) hosts, ulong currentSlotRevision, CancellationToken cancellationToken)
    {
        var first = hosts.First.Services.Require<CatalogHostState>();
        var second = hosts.Second.Services.Require<CatalogHostState>();
        var candidate = CatalogInitialPlacement.GroupIdFor(first.Genesis!.Manifest.ClusterId, "n4");
        var firstGroups = hosts.First.Services.Require<ReplicaGroupRegistry>();
        var secondGroups = hosts.Second.Services.Require<ReplicaGroupRegistry>();
        var storageId = candidate.ToString("N");
        await (firstGroups, secondGroups, storageId).WaitUntilAsync(
            static state => state.firstGroups.TryGetLog(state.storageId, out _) && state.secondGroups.TryGetLog(state.storageId, out _),
            cancellationToken);

        var placed = first.State!.Current!.Groups!.FindPlan(candidate)!;
        var replicated = second.State!.Current!.Groups!.FindPlan(candidate)!;
        _ = await Assert.That(first.State.Current.Groups.Placements.Length).IsEqualTo(4);
        _ = await Assert.That(second.State.Current.Groups.Placements.Length).IsEqualTo(4);
        _ = await Assert.That(placed.PreferredLeader).IsEqualTo("n4");
        _ = await Assert.That(placed.Voters.Length).IsEqualTo(3);
        var voters = new HashSet<string>(placed.Voters, StringComparer.Ordinal);
        _ = await Assert.That(voters.Count).IsEqualTo(3);
        _ = await Assert.That(voters.Contains("n4")).IsTrue();
        _ = await Assert.That(placed.Voters.AsSpan().SequenceEqual(replicated.Voters.AsSpan())).IsTrue();
        _ = await Assert.That(hosts.First.Services.Require<IServerClientPool>().ForNode("n4")).IsNotNull();
        _ = await Assert.That(hosts.Second.Services.Require<IServerClientPool>().ForNode("n4")).IsNotNull();
        _ = await Assert.That(first.State.Current.Slots!.Revision).IsEqualTo(currentSlotRevision);
        _ = await Assert.That(second.State.Current.Slots!.Revision).IsEqualTo(currentSlotRevision);
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private sealed record LearnerImage(LargeReplicaImage Image, ulong Through)
    {
        internal static async Task<LearnerImage> PrepareAsync(
            (ServerApplication First, ServerApplication Second) hosts,
            (Uri First, Uri Second) addresses,
            (CatalogSlotRange Range, string Key) placement,
            CancellationToken token)
        {
            var group = placement.Range.GroupId.ToString("N");
            var original = hosts.First.Services.Require<ReplicaGroupCommitters>();
            var other = hosts.Second.Services.Require<ReplicaGroupCommitters>();
            var primary = original.FindAuthorized(group);
            var leader = primary != null ? hosts.First : hosts.Second;
            var committer = ThrowHelper.Required(primary ?? other.FindAuthorized(group), "No data group leader serves the snapshot.");

            using var channel = CreateBinaryChannel(primary != null ? addresses.First : addresses.Second);
            var tag = placement.Key[placement.Key.IndexOf('{', StringComparison.Ordinal)..];
            LargeReplicaImage image;
            try
            {
                image = await LargeReplicaImage.StoreAsync(new CacheWireClient(channel), tag, token);
            }
            catch (ServerCallException ex)
            {
                var details = await CatalogElectionDiagnostics.DescribeAsync([(hosts.First, addresses.First), (hosts.Second, addresses.Second)], group, null, token);
                throw new InvalidOperationException($"Snapshot write refused via {(primary != null ? addresses.First : addresses.Second)} for {tag}: {ex.Message} {details}", ex);
            }

            _ = await Assert.That(committer.Registry.TryGetLog(group, out var log)).IsTrue();
            var boundary = (await log!.GetStatusAsync(token)).CommitIndex;
            var journal = leader.Services.Require<IJournalCoordinator>();
            await (Committer: committer, Log: log, Journal: journal, Through: boundary).WaitUntilValueAsync(
                static async (state, stopping) =>
                {
                    _ = await state.Committer.CompactOwnedLogAsync(new ReplicaLogCompactionPolicy(1, 1, 1), state.Journal, stopping);
                    return (await state.Log.GetRetentionAsync(stopping)).SnapshotIndex >= state.Through;
                },
                TimeSpan.FromSeconds(30),
                token);
            return new LearnerImage(image, boundary);
        }

        internal async Task VerifyAsync(ServerApplication candidate, string group, IFollowerLog log, CancellationToken token)
        {
            _ = await Assert.That((await log.GetRetentionAsync(token)).SnapshotIndex).IsGreaterThanOrEqualTo(Through);
            await Image.VerifyAsync(candidate, group, token);
        }
    }

    internal static class VoterHost
    {
        internal static Task<ServerApplication> StartManualHandoffAsync(
            ClusterIdentity identity,
            (ClusterNode Node, ServerPeer[] Peers) members,
            string? path,
            string directory,
            CancellationToken cancellationToken,
            Action<TestServiceCollection>? configure = null,
            (Uri? Resp, TimeProvider? Clock) options = default)
        {
            // The scenario drives catalog transitions across elections and restarts.
            configure += ManualWorker.Suppress<CatalogHandoffWorker>;
            return StartVoterAsync(identity, members, path, directory, cancellationToken, configuration: (options.Resp, null, options.Clock, configure));
        }

        internal static Task<ServerApplication> StartDataVoterAsync(
            ClusterIdentity identity,
            (ClusterNode Node, ServerPeer[] Peers, int Replicas) members,
            string? path,
            string directory,
            CancellationToken cancellationToken,
            (SquirixServerJoinOptions? Settings, Guid Cluster)? joining = null,
            (Uri? Resp, SquirixServerMetadataReplacementOptions? Replacement, TimeProvider? Clock, Action<TestServiceCollection>? Services, int? DiagnosticSlot) configuration = default) =>
            StartBoundVoterAsync(identity, (members.Node, members.Peers, members.Replicas, null), path, directory, cancellationToken, joining, configuration);

        internal static async Task<ServerApplication> StartBoundVoterAsync(
            ClusterIdentity identity,
            (ClusterNode Node, ServerPeer[] Peers, int Replicas, int? RestoredPort) members,
            string? path,
            string directory,
            CancellationToken cancellationToken,
            (SquirixServerJoinOptions? Settings, Guid Cluster)? joining = null,
            (Uri? Resp, SquirixServerMetadataReplacementOptions? Replacement, TimeProvider? Clock, Action<TestServiceCollection>? Services, int? DiagnosticSlot) configuration = default)
        {
            var topology = new TopologyOptions(members.Peers) { NodeId = members.Node.NodeId, Uri = members.Node.Uri, ReplicaCount = members.Replicas };
            var (_, mtls, certificate, _, _) = await ClusterIdentity.ResolveForBindAsync(identity, topology, null, cancellationToken);
            var services = TestNodeBuilder.CreateServices();
            _ = await services.ConfigureNodeAsync(
                options =>
                {
                    options.NodeId = members.Node.NodeId;
                    options.Uri = members.Node.Uri;
                    options.GenesisManifestPath = path;
                    options.Join = joining?.Settings;
                    options.MetadataReplacement = configuration.Replacement;
                    options.ClusterId = joining?.Cluster.ToString("D") ?? "cluster";
                    options.ReplicaCount = members.Replicas;
                    options.RebalanceDiagnosticSlot = configuration.DiagnosticSlot;
                    options.ReplicationEnabled = true;
                    options.AutomaticFailoverEnabled = true;
                    options.QuorumReadsEnabled = true;
                    options.UsePersistence(directory);
                },
                null,
                false,
                args =>
                {
                    // A restarted child has a separate port allocator, but its durable membership still names the original endpoint.
                    args.MtlsOptions = members.RestoredPort is { } port ? mtls! with { InternalListenPort = port } : mtls;
                    args.Certificate = certificate;
                    args.ManagementUri = new Uri("https://127.0.0.1:0");
                    args.RespUri = configuration.Resp;
                    args.ServerCertificate = DevelopmentCertificate.Shared;
                },
                cancellationToken);
            if (configuration.Clock != null)
                services = services.RemoveAll<TimeProvider>().AddSingleton<TimeProvider>(configuration.Clock);

            configuration.Services?.Invoke(services);

            ListenPortPool.IntegrationTests.ReleasePort(topology.Uri.Port);
            if (configuration.Resp is { } resp)
                ListenPortPool.IntegrationTests.ReleasePort(resp.Port);

            var application = services.BuildNode();
            await SquirixServer.ApplicationHandle.StartWithRollbackAsync(
                application, static (node, token) => ServerHostingComposition.OpenStorageAsync(node.Services, token), cancellationToken);
            return application;
        }
    }

    private static class Rebalance
    {
        internal static async Task<(CatalogSlotMove Move, string Key)> PrepareMoveAsync(
            CatalogCheckpoint catalog,
            string joiningNode,
            (ServerApplication First, ServerApplication Second) hosts,
            (Uri First, Uri Second) clients,
            CancellationToken token)
        {
            var groups = ImmutableArray.CreateBuilder<Guid>();
            foreach (var group in catalog.Groups!.Placements)
                groups.Add(group.Plan.GroupId);

            var target = CatalogInitialPlacement.GroupIdFor(catalog.ClusterId, joiningNode);
            groups.Add(target);
            var move = catalog.Slots!.PlanMoves(groups.DrainToImmutable(), [], 1)[0];
            _ = await Assert.That(move.Target).IsEqualTo(target);
            var only = new CatalogSlotRange(move.Slot, move.Slot + 1, move.Source, move.Epoch);
            var key = KeyInRange(in only, "rebalance");
            await WriteToLeaderAsync(hosts, clients, key, token);
            return (move, key);
        }

        internal static async Task VerifyAutomaticMoveAsync(
            CatalogHostState catalog, (CatalogSlotMove Move, string Key) moved, CacheWireClient client, CancellationToken token)
        {
            await (Catalog: catalog, Move: moved.Move).WaitUntilAsync(
                static state => state.Catalog.Current?.Slots?.Find(state.Move.Slot).GroupId == state.Move.Target,
                TimeSpan.FromSeconds(45),
                TimeProvider.System,
                token);
            _ = await Assert.That(catalog.Current!.Slots!.Find(moved.Move.Slot).Epoch).IsEqualTo(moved.Move.Epoch + 1);
            await VerifyReadAsync(client, moved.Key, token, true);
            await VerifyTopologyAsync(catalog, moved.Move, client, token);
        }

        internal static async Task VerifyAdmittedPeerDeniedAsync(
            ServerApplication candidate, ServerApplication seed, CatalogSlotMove move, Guid cluster, CancellationToken token)
        {
            var pool = candidate.Services.Require<IServerClientPool>();
            var remote = seed.Services.Require<CatalogHostState>().LocalNodeId;
            using var lease = pool.LeaseChannel(remote, token);
            var intent = new HandoffInterval(move.Slot, move.Source, move.Target, move.Epoch, 1000, 1001, null, null);
            var request = new HandoffPeerRequest { Intent = intent, Cluster = cluster, Step = HandoffPeerStep.Freeze };
            var result = lease.Client.SendAsync(PeerOperation.SlotHandoff, request, HandoffPeerReceipt.Parser, lease.Token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(result, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.PermissionDenied);
        }

        internal static async Task VerifyPublishedGroupAsync(CatalogHostState catalog, string owner, Guid cluster, CancellationToken token)
        {
            var group = CatalogInitialPlacement.GroupIdFor(cluster, owner);
            await (Catalog: catalog, Group: group).WaitUntilAsync(
                static state => state.Catalog.Current?.Groups?.HasProof(state.Group) == true,
                token);
            var placement = catalog.Current!.Groups!.FindPlacement(group)!;
            _ = await Assert.That(placement.Proof!.OperationId).IsEqualTo(placement.Plan.OperationId);
            _ = await Assert.That(placement.Proof.CommitIndex).IsGreaterThan(placement.Proof.ConfigurationIndex);
        }

        private static async Task VerifyTopologyAsync(CatalogHostState catalog, CatalogSlotMove move, CacheWireClient client, CancellationToken token)
        {
            var response = await client.ReadTopologyAsync(1, token);
            _ = await Assert.That((response.Version, response.ClusterId)).IsEqualTo((1U, catalog.Current!.ClusterId.ToString("N")));
            var range = response.Ranges.Find(range => range.FirstSlot <= move.Slot && move.Slot < range.EndSlot)!;
            _ = await Assert.That((range.GroupId, range.Epoch)).IsEqualTo((move.Target.ToString("N"), move.Epoch + 1));
            var group = response.Groups.Find(group => string.Equals(group.GroupId, range.GroupId, StringComparison.Ordinal))!;
            _ = await Assert.That(group.LeaderTerm).IsGreaterThanOrEqualTo(2UL);
            _ = await Assert.That(group.Voters.Count).IsEqualTo(3);
            var leader = response.Nodes.Find(node => string.Equals(node.NodeId, group.LeaderNodeId, StringComparison.Ordinal))!;
            CatalogNodeIdentity? found = null;
            foreach (var admission in catalog.Current.Membership!.Admissions)
            {
                if (string.Equals(admission.Node.NodeId, leader.NodeId, StringComparison.Ordinal))
                    found = admission.Node;
            }

            _ = await Assert.That(found).IsNotNull();
            _ = await Assert.That((leader.NativeAddress, leader.RespAddress, leader.PeerAddress))
                .IsEqualTo((found!.NativeAddress.AbsoluteUri, found.RespAddress.AbsoluteUri, found.PeerAddress.AbsoluteUri));
            var unsupported = client.ReadTopologyAsync(2, token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(unsupported, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.FailedPrecondition);
        }
    }
}
