using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Wire.Replication;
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
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Starts real mTLS listeners for the metadata voters before any data groups exist.</summary>
public sealed class CatalogElectionHostingTests : NodeIntegrationTestBase
{
    /// <summary>Bootstrap diagnostics distinguish a pending current-term commit from a missing catalog proof.</summary>
    [Test]
    public async Task BootstrapReportsProofBlocker()
    {
        var plan = new CatalogGroupPlan(Id(1), Id(2), "n1", ["n1", "n2", "n3"]);
        var voting = new ReplicaVotingRecord(2, 1, plan.Voters, ReplicaVotingConfiguration.Stable(plan.Voters.Length));
        var status = new FollowerLogStatus(plan.StorageId, default, 1, 3, "n1", 4, 3, 3, 3, FollowerLogReadiness.Ready, GroupMemberState.Complete)
        {
            VotingConfiguration = voting,
        };

        _ = await Assert.That(CatalogElectionDiagnostics.ProofStatus(plan, in status, 2)).IsEqualTo("no-current-term-commit");
        var committed = status with { CommitIndex = 4 };
        _ = await Assert.That(CatalogElectionDiagnostics.ProofStatus(plan, in committed, 3)).IsEqualTo("proof-not-recorded");
        var pending = status with { CommitIndex = 1, LastAppliedIndex = 1 };
        _ = await Assert.That(CatalogElectionDiagnostics.ProofStatus(plan, in pending, 1)).IsEqualTo("configuration-uncommitted");
    }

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
        var manifest = RangeHostingManifest.Create(Id(80), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        using var firstDirectory = new TempDirectory("catalog-host-first");
        using var secondDirectory = new TempDirectory("catalog-host-second");
        using var manifestDirectory = new TempDirectory("catalog-explicit-manifest");
        var path = Path.Join(manifestDirectory, "genesis.json");
        await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), cancellationToken);
        try
        {
            var durableRevision = await Admission.CommitGenesisAsync(ownedIdentity, nodes, peers, applicant, (firstDirectory, secondDirectory), path, cancellationToken);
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
        var manifest = RangeHostingManifest.Create(Id(81), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]);
        using var firstDirectory = new TempDirectory("catalog-join-first");
        using var secondDirectory = new TempDirectory("catalog-join-second");
        using var candidateDirectory = new TempDirectory("catalog-running-candidate");
        using var manifestDirectory = new TempDirectory("catalog-join-configuration");
        var path = Path.Join(manifestDirectory, "genesis.json");
        await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), cancellationToken);
        try
        {
            (CatalogAdmission Admission, RangeRoute Learner, RangeRoute Moved, LargeReplicaImage? Image) admitted;
            var gate = new LearnerProofGate();
            var timing = new CandidateTiming();
            var voters = await VoterHost.StartVotersAsync(
                StartVoterAsync(ownedIdentity, (nodes[0], peers), path, firstDirectory, cancellationToken, configuration: (null, null, null, gate.Bind)),
                StartVoterAsync(ownedIdentity, (nodes[1], peers), path, secondDirectory, cancellationToken, configuration: (null, null, null, gate.Bind)));
            await using (var first = voters[0])
            await using (var second = voters[1])
            {
                timing.Mark("start-voters");
                admitted = await Admission.JoinCandidateAsync(ownedIdentity, (nodes[3], peers), (first, second), candidateDirectory, (manifest.ClusterId, large, applicant, gate), timing, cancellationToken);
            }

            timing.Mark("shutdown");
            var dataDirectory = Path.Join(candidateDirectory, RangeVolume.DataName);
            var groupId = admitted.Learner.Owner.ToString("N");
            var image = admitted.Image == null ? null : await admitted.Image.ForRestartAsync(dataDirectory, groupId, cancellationToken, manifest.ClusterId);
            await using var resumed = await StartVoterAsync(ownedIdentity, (nodes[3], peers), null, candidateDirectory, cancellationToken, (null, manifest.ClusterId));
            await Admission.VerifyRecoveryAsync(resumed, nodes[3].NodeId, dataDirectory, admitted, image, cancellationToken);
            timing.Mark("restart-and-verify");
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

    internal static string KeyInRange(in RangeRoute range, string purpose)
    {
        for (var index = 0; index < 4096; index++)
        {
            var key = $"{purpose}-{index}";
            var hash = RangePartitioner.Hash(key);
            if (hash >= range.Start && hash < range.End)
                return key;
        }

        throw new InvalidOperationException("No generated test key was placed in the requested range.");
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

    internal static async Task EnrollHostAsync((ServerApplication First, ServerApplication Second) hosts, string node, CancellationToken token)
    {
        var result = await CommitPlacementAsync(
            hosts,
            state =>
        {
            var member = state.Membership!.FindNode(node)!;
            var host = state.Ranges!.Metadata.Budget!.Hosts[0] with
            {
                NodeId = node,
                Incarnation = member.Incarnation,
                Host = node,
                Domain = node,
                EnrolledAt = 0,
                Foreground = new(100000000, 0, 100000, 1000),
            };
            return new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: new RangeCatalogCommand(RangeCatalogAction.EnrollHost, state.Revision, Host: host));
        },
            token);
        var enrolled = result.Ranges!.Metadata.Budget!.Hosts[^1];
        _ = await Assert.That((enrolled.NodeId, enrolled.EnrolledAt)).IsEqualTo((node, result.Revision));
    }

    internal static async Task AssignLearnerAsync(
        (ServerApplication First, ServerApplication Second) hosts, Guid group, string candidate, string replaced, CancellationToken token)
    {
        var plan = new CatalogLearnerPlan(Guid.NewGuid(), group, candidate, replaced);
        var result = await CommitPlacementAsync(hosts, state => new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.AssignLearner, null, null, null, Learner: plan), token);

        _ = await Assert.That(result.Groups!.FindPlacement(group)!.Learner!.Plan).IsEqualTo(plan);
    }

    internal static async Task<Guid> VerifyExpansionAsync(
        (ServerApplication First, ServerApplication Second) hosts,
        ulong currentRangeRevision,
        CancellationToken cancellationToken,
        (ServerApplication First, ServerApplication Second, ServerApplication Joined)? dataVoters = null)
    {
        var first = hosts.First.Services.Require<CatalogHostState>();
        var second = hosts.Second.Services.Require<CatalogHostState>();
        var plan = RangeGroupAllocation.CreateOnline(first.Genesis!.Manifest.ClusterId, Guid.NewGuid(), "n4", ["n1", "n2", "n4"]);
        var candidate = plan.GroupId;
        var expected = first.Current!.Groups!.Placements.Length + 1;
        var coordinator = hosts.First.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId) != null
            ? hosts.First
            : hosts.Second;
        var worker = PlacementWorker(coordinator);
        Guid? expectedId = candidate;
        var cluster = first.Genesis.Manifest.ClusterId;
        var operation = plan.OperationId;
        _ = await Assert.That(await worker.DeclareGroupAsync(cluster, operation, "n4", ["n4", "n1", "n2"], cancellationToken)).IsEqualTo(expectedId);
        _ = await Assert.That(await worker.DeclareGroupAsync(cluster, operation, "n4", ["n1", "n2", "n4"], cancellationToken)).IsEqualTo(expectedId);
        _ = await Assert.That(await worker.DeclareGroupAsync(cluster, operation, "n1", ["n1", "n2", "n4"], cancellationToken)).IsNull();
        _ = await Assert.That(await worker.DeclareGroupAsync(Guid.NewGuid(), operation, "n4", ["n1", "n2", "n4"], cancellationToken)).IsNull();

        // The catalog leader can be n3, which has no local log for the n1/n2/n4 placement.
        var firstGroups = (dataVoters?.First ?? hosts.First).Services.Require<ReplicaGroupRegistry>();
        var secondGroups = (dataVoters?.Second ?? hosts.Second).Services.Require<ReplicaGroupRegistry>();
        var joinedGroups = dataVoters?.Joined.Services.Require<ReplicaGroupRegistry>();
        var storageId = candidate.ToString("N");
        await (first, second, candidate, firstGroups, secondGroups, joinedGroups, storageId).WaitUntilAsync(
            static state => state.first.Current?.Groups?.FindPlan(state.candidate) != null &&
                            state.second.Current?.Groups?.FindPlan(state.candidate) != null &&
                            state.firstGroups.TryGetLog(state.storageId, out _) &&
                            state.secondGroups.TryGetLog(state.storageId, out _) &&
                            state.joinedGroups?.TryGetLog(state.storageId, out _) != false,
            cancellationToken);

        var placed = first.State!.Current!.Groups!.FindPlan(candidate)!;
        var replicated = second.State!.Current!.Groups!.FindPlan(candidate)!;
        _ = await Assert.That(first.State.Current.Groups.Placements.Length).IsEqualTo(expected);
        _ = await Assert.That(second.State.Current.Groups.Placements.Length).IsEqualTo(expected);
        _ = await Assert.That(placed.PreferredLeader).IsEqualTo("n4");
        _ = await Assert.That(placed.Voters.Length).IsEqualTo(3);
        var voters = new HashSet<string>(placed.Voters, StringComparer.Ordinal);
        _ = await Assert.That(voters.Count).IsEqualTo(3);
        _ = await Assert.That(voters.Contains("n4")).IsTrue();
        _ = await Assert.That(placed.Voters.AsSpan().SequenceEqual(replicated.Voters.AsSpan())).IsTrue();
        _ = await Assert.That(hosts.First.Services.Require<IServerClientPool>().ForNode("n4")).IsNotNull();
        _ = await Assert.That(hosts.Second.Services.Require<IServerClientPool>().ForNode("n4")).IsNotNull();
        _ = await Assert.That(first.State.Current.Ranges!.Revision).IsEqualTo(currentRangeRevision);
        _ = await Assert.That(second.State.Current.Ranges!.Revision).IsEqualTo(currentRangeRevision);
        return candidate;
    }

    internal static RangePlacementWorker PlacementWorker(ServerApplication coordinator)
    {
        var workers = new List<RangePlacementWorker>();
        foreach (var service in coordinator.Services.All<INodeService>())
        {
            if (service is RangePlacementWorker worker)
                workers.Add(worker);
        }

        return workers.Count == 1 ? workers[0] : throw new InvalidOperationException("Expected one placement worker.");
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

    private static async Task<CatalogCheckpoint> CommitPlacementAsync(
        (ServerApplication First, ServerApplication Second) hosts, Func<CatalogCheckpoint, CatalogLogCommand> command, CancellationToken token)
    {
        var metadata = hosts.First.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId) ??
            hosts.Second.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId) ??
            ThrowHelper.Throw<ReplicaGroupCommitter>(new InvalidOperationException("Neither metadata voter currently holds authority."));

        var published = await metadata.CommitCatalogAsync(command(metadata.Applier.Catalog!.Current!), token);
        var first = hosts.First.Services.Require<CatalogHostState>();
        var second = hosts.Second.Services.Require<CatalogHostState>();
        await (first, second, published.Revision).WaitUntilAsync(
            static state => state.first.Current?.Revision >= state.Revision && state.second.Current?.Revision >= state.Revision, token);
        return published;
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    internal static class VoterHost
    {
        internal static async Task<ServerApplication[]> StartVotersAsync(params Task<ServerApplication>[] starts)
        {
            try
            {
                return await Task.WhenAll(starts);
            }
            catch
            {
                // WhenAll settles every start before we release the successful siblings.
                var stops = new Task[starts.Length];
                for (var i = 0; i < starts.Length; i++)
                    stops[i] = starts[i].IsCompletedSuccessfully ? (await starts[i]).DisposeAsync().AsTask() : Task.CompletedTask;
                await Task.WhenAll(stops);
                throw;
            }
        }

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
            (Uri? Resp, SquirixServerMetadataReplacementOptions? Replacement, TimeProvider? Clock, Action<TestServiceCollection>? Services, int? RebalanceConcurrency) configuration = default) =>
            StartBoundVoterAsync(identity, (members.Node, members.Peers, members.Replicas, null), (path, directory), cancellationToken, joining, configuration);

        internal static async Task<ServerApplication> StartBoundVoterAsync(
            ClusterIdentity identity,
            (ClusterNode Node, ServerPeer[] Peers, int Replicas, int? RestoredPort) members,
            (string? Path, string Directory) paths,
            CancellationToken cancellationToken,
            (SquirixServerJoinOptions? Settings, Guid Cluster)? joining = null,
            (Uri? Resp, SquirixServerMetadataReplacementOptions? Replacement, TimeProvider? Clock, Action<TestServiceCollection>? Services, int? RebalanceConcurrency) configuration = default,
            MtlsOptions? childTls = null)
        {
            var topology = new TopologyOptions(members.Peers) { NodeId = members.Node.NodeId, Uri = members.Node.Uri, ReplicaCount = members.Replicas };
            var mtls = childTls;
            MtlsCertificate? certificate;
            if (childTls == null)
                (_, mtls, certificate, _, _) = await ClusterIdentity.ResolveForBindAsync(identity, topology, null, cancellationToken);
            else
                certificate = MtlsCertificate.Load(childTls, members.Node.Uri.Port, true, members.Node.NodeId);

            var services = TestNodeBuilder.CreateServices();
            _ = await services.ConfigureNodeAsync(
                options =>
                {
                    options.NodeId = members.Node.NodeId;
                    options.Uri = members.Node.Uri;
                    options.GenesisManifestPath = paths.Path;
                    options.Join = joining?.Settings;
                    options.MetadataReplacement = configuration.Replacement;
                    options.ClusterId = joining?.Cluster.ToString("D") ?? "cluster";
                    options.ReplicaCount = members.Replicas;
                    options.RebalanceConcurrency = configuration.RebalanceConcurrency ?? 1;
                    options.ReplicationEnabled = true;
                    options.AutomaticFailoverEnabled = true;
                    options.QuorumReadsEnabled = true;
                    options.UsePersistence(paths.Directory);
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
                services = services.RemoveAll<TimeProvider>().AddSingleton(configuration.Clock);

            configuration.Services?.Invoke(services);

            // The parent releases the child voter’s manifest ports before launch. Opening a pool
            // in the child would claim an unrelated process slice just to release an unheld port.
            if (childTls == null)
            {
                ListenPortPool.IntegrationTests.ReleasePort(topology.Uri.Port);
                if (configuration.Resp is { } resp)
                    ListenPortPool.IntegrationTests.ReleasePort(resp.Port);
            }

            var application = services.BuildNode();
            await SquirixServer.ApplicationHandle.StartWithRollbackAsync(
                application, static (node, token) => ServerHostingComposition.OpenStorageAsync(node.Services, token), cancellationToken);
            return application;
        }
    }

    internal sealed class LearnerProofGate
    {
        private string? _group;

        internal void Bind(TestServiceCollection services) =>
            _ = services.RemoveAll<IReplicaBootstrapGateway>().AddSingleton<IReplicaBootstrapGateway>(
                sp => new Gateway(this, new ReplicaBootstrapRpcGateway(sp.Require<IServerClientPool>())));

        internal void Hold(string group) => Volatile.Write(ref _group, group);

        internal void Release() => Volatile.Write(ref _group, null);

        private sealed class Gateway : IReplicaBootstrapGateway
        {
            private readonly LearnerProofGate _gate;
            private readonly IReplicaBootstrapGateway _inner;

            internal Gateway(LearnerProofGate gate, IReplicaBootstrapGateway inner)
            {
                _gate = gate;
                _inner = inner;
            }

            public Task<ReplicaMemberStatus> GetStatusAsync(string nodeId, ReplicaRpcHeader header, CancellationToken cancellationToken)
            {
                // Withhold only the catalog's learner observation, leaving repair and elections live.
                return header.Term == 0 && string.Equals(nodeId, "n4", StringComparison.Ordinal) &&
                    string.Equals(header.GroupId, Volatile.Read(ref _gate._group), StringComparison.Ordinal)
                        ? throw new IOException("The learner status is temporarily unavailable to the catalog.")
                        : _inner.GetStatusAsync(nodeId, header, cancellationToken);
            }

            public Task<ReplicaBootstrapOfferResult> OfferAsync(string nodeId, ReplicaRpcHeader header, CancellationToken cancellationToken) =>
                _inner.OfferAsync(nodeId, header, cancellationToken);
        }
    }

    private static class Admission
    {
        internal static async Task VerifyRecoveryAsync(
            ServerApplication resumed,
            string node,
            string dataDirectory,
            (CatalogAdmission Admission, RangeRoute Learner, RangeRoute Moved, LargeReplicaImage? Image) admitted,
            LargeReplicaImage? image,
            CancellationToken cancellationToken)
        {
            var groupId = admitted.Learner.Owner.ToString("N");
            var recovered = resumed.Services.Require<CatalogHostState>();
            _ = await Assert.That(recovered.Current!.Membership!.Contains(node)).IsTrue();
            _ = await Assert.That((await new CatalogJoinStore(dataDirectory, true).ReadReceiptAsync(cancellationToken))!.Admission).IsEqualTo(admitted.Admission);
            _ = await Assert.That(resumed.Services.Require<ReplicaGroupRegistry>().TryGetLog(CatalogLogCommand.GroupId, out _)).IsFalse();
            _ = await Assert.That(recovered.Current.Ranges!.Routes.AsSpan().Contains(admitted.Moved)).IsTrue();
            var range = admitted.Learner;
            _ = await Assert.That(recovered.Current.Groups!.FindPlacement(range.Owner)!.Learner!.Proof).IsNotNull();
            var registry = resumed.Services.Require<ReplicaGroupRegistry>();
            await (Registry: registry, GroupId: groupId).WaitUntilAsync(
                static state => state.Registry.TryGetLog(state.GroupId, out _),
                cancellationToken);
            _ = await Assert.That(registry.TryGetLog(groupId, out var log)).IsTrue();
            await AssertCommittedVotingAsync(log!, node, cancellationToken);
            var promotion = recovered.Current.Groups.FindPlacement(range.Owner)!.Learner!.Promotion;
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

        internal static async Task<(CatalogAdmission Admission, RangeRoute Learner, RangeRoute Moved, LargeReplicaImage? Image)> JoinCandidateAsync(
            ClusterIdentity identity, (ClusterNode Node, ServerPeer[] Peers) members, (ServerApplication First, ServerApplication Second) hosts, string directory, (Guid Cluster, bool Large, CatalogNodeIdentity Node, LearnerProofGate Gate) scenario, CandidateTiming timing, CancellationToken token)
        {
            var (cluster, large, node, gate) = scenario;
            var dataDirectory = Path.Join(directory, RangeVolume.DataName);
            var settings = new SquirixServerJoinOptions
            {
                PeerAddress = node.PeerAddress,
                NativeAddress = node.NativeAddress,
                RespAddress = node.RespAddress,
                Seeds = [JoinSeed(members.Peers[2])],
            };

            // The candidate contacts only the offline voter while the live majority prepares the data.
            var addresses = (members.Peers[0].Uri, members.Peers[1].Uri);
            var pending = VerifyUnavailableAsync(identity, members, directory, settings, cluster, dataDirectory, token);
            var preparation = PrepareSourceAsync(hosts, addresses, large, token);
            await Task.WhenAll(pending, preparation);
            var pendingOperation = await pending;
            var (revision, learnerRange, moving, key, snapshotKey, image) = await preparation;
            timing.Mark("ready-to-retry");

            settings.Seeds = [JoinSeed(members.Peers[2]), JoinSeed(members.Peers[0]), JoinSeed(members.Peers[1])];
            await using var candidate = await StartVoterAsync(identity, members, null, directory, token, (settings, cluster));
            var catalog = candidate.Services.Require<CatalogHostState>();
            await EnrollHostAsync(hosts, node.NodeId, token);
            timing.Mark("join");
            var target = await VerifyExpansionAsync(hosts, revision, token);
            await VerifyTargetAsync(candidate, target, token);
            await Rebalance.VerifyPublishedGroupAsync(catalog, target, token);
            var change = Rebalance.Transfer(catalog.Current!, in moving, target);
            await Rebalance.VerifyAdmittedPeerDeniedAsync(candidate, hosts.First, change, cluster, token);
            using var channel = CreateBinaryChannel(members.Node.Uri);
            var client = new CacheWireClient(channel);
            timing.Mark("expansion");
            await VerifyLearnerAsync((hosts.First, candidate), (learnerRange, snapshotKey, image), (hosts, addresses, gate), timing, token);
            timing.Mark("promotion");
            await Rebalance.VerifyAutomaticMoveAsync(hosts, catalog, (change, key), client, token);
            timing.Mark("move");
            var moved = change.Successors[0];
            var admission = await VerifyJoinAsync(client, moved, dataDirectory, pendingOperation, token);
            timing.Mark("verify-join");
            return (admission, learnerRange, moved, image?.Image);
        }

        internal static async Task AssertCommittedVotingAsync(IFollowerLog log, string node, CancellationToken token)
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
            return;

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

        internal static async Task<ulong> CommitGenesisAsync(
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
            _ = await Assert.That(catalogCheck).IsEqualTo(("catalog_map", ReadinessResult.Unhealthy("The metadata group has not committed a serving range map.")));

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
                static pair => pair.left.State!.Current?.Ranges?.Revision > 0 && pair.right.State!.Current?.Ranges?.Revision > 0,
                TimeSpan.FromSeconds(40),
                TimeProvider.System,
                cancellationToken);

            var ranges = left.State.Current.Ranges!;
            _ = await Assert.That(ranges.Revision).IsEqualTo(right.State.Current.Ranges!.Revision);
            _ = await Assert.That(ranges.Routes.AsSpan().SequenceEqual(right.State.Current.Ranges.Routes.AsSpan())).IsTrue();
            _ = await Assert.That(ranges.Routes.Length).IsEqualTo(3);
            _ = await Assert.That(first.Services.Require<ReplicaGroupRegistry>().GroupIds.Count).IsEqualTo(4);
            await WriteToLeaderAsync((first, second), (nodes[0].Uri, nodes[1].Uri), "initial{catalog}", cancellationToken);
            await VerifyJoinAsync(identity, (first, second), peers, applicant, left.Genesis.Manifest.ClusterId, cancellationToken);
            await EnrollHostAsync((first, second), "n4", cancellationToken);
            _ = await VerifyExpansionAsync((first, second), ranges.Revision, cancellationToken);
            return left.State.Current.Membership!.Revision;
        }

        private static async Task<(ulong Revision, RangeRoute Learner, RangeRoute Moving, string Key, string SnapshotKey, LearnerImage? Image)> PrepareSourceAsync(
            (ServerApplication First, ServerApplication Second) hosts, (Uri First, Uri Second) addresses, bool large, CancellationToken token)
        {
            var timing = new CandidateTiming();
            var seed = hosts.First.Services.Require<CatalogHostState>();
            await seed.WaitUntilAsync(static state => state.Current?.Ranges?.Revision > 0, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            var ranges = seed.Current!.Ranges!;
            timing.Mark("genesis");
            var learnerRange = ranges.Routes[0];
            var moving = ranges.Routes[1];
            var key = KeyInRange(in moving, "rebalance");
            await WriteToLeaderAsync(hosts, addresses, key, token);
            var snapshotKey = KeyInRange(in learnerRange, "snapshot");
            await WriteToLeaderAsync(hosts, addresses, snapshotKey, token);
            timing.Mark("seed-writes");
            var image = large ? await LearnerImage.PrepareAsync(hosts, addresses, (learnerRange, snapshotKey), token) : null;
            timing.Mark("prepare-image");
            return (ranges.Revision, learnerRange, moving, key, snapshotKey, image);
        }

        private static async Task<byte[]> VerifyUnavailableAsync(
            ClusterIdentity identity,
            (ClusterNode Node, ServerPeer[] Peers) members,
            string directory,
            SquirixServerJoinOptions settings,
            Guid cluster,
            string dataDirectory,
            CancellationToken token)
        {
            var timing = new CandidateTiming();
            var unavailable = StartVoterAsync(identity, members, null, directory, token, (settings, cluster));
            _ = await NodeAsyncAssert.ThrowsAsync<IOException>(unavailable, TimeSpan.FromSeconds(15), TimeProvider.System, token);
            timing.Mark("failed-join");
            _ = await Assert.That(File.Exists(Path.Join(dataDirectory, CatalogJoinStore.RequestName))).IsTrue();
            _ = await Assert.That(File.Exists(Path.Join(dataDirectory, CatalogJoinStore.ReceiptName))).IsFalse();
            return await File.ReadAllBytesAsync(Path.Join(dataDirectory, CatalogJoinStore.RequestName), token);
        }

        private static async Task<CatalogAdmission> VerifyJoinAsync(
            CacheWireClient client, RangeRoute moved, string dataDirectory, byte[] pendingOperation, CancellationToken token)
        {
            await VerifyWriteAsync(client, KeyInRange(in moved, "joining-entry-point"), token);
            var receipt = await new CatalogJoinStore(dataDirectory, true).ReadReceiptAsync(token);
            var requestBytes = await File.ReadAllBytesAsync(Path.Join(dataDirectory, CatalogJoinStore.RequestName), token);
            _ = await Assert.That(requestBytes.AsSpan().SequenceEqual(pendingOperation)).IsTrue();
            return receipt!.Admission;
        }

        private static async Task VerifyTargetAsync(ServerApplication candidate, Guid target, CancellationToken token)
        {
            var groups = candidate.Services.Require<ReplicaGroupRegistry>();
            var groupId = target.ToString("N");
            await (groups, groupId).WaitUntilValueAsync(
                static async (state, cancellationToken) =>
                    state.groups.TryGetLog(state.groupId, out var log) &&
                    await log.GetStatusAsync(cancellationToken) is { CurrentTerm: >= 2, CommitIndex: >= 2 },
                TimeSpan.FromSeconds(25),
                token);
            _ = await Assert.That(groups.TryGetLog(CatalogLogCommand.GroupId, out _)).IsFalse();
        }

        private static async Task VerifyLearnerAsync(
            (ServerApplication Source, ServerApplication Candidate) hosts,
            (RangeRoute Range, string SnapshotKey, LearnerImage? Large) data,
            ((ServerApplication First, ServerApplication Second) Originals, (Uri First, Uri Second) Native, LearnerProofGate Gate) source,
            CandidateTiming timing,
            CancellationToken token)
        {
            var registry = hosts.Candidate.Services.Require<ReplicaGroupRegistry>();
            var id = data.Range.Owner.ToString("N");

            // Preserve the learner boundary until the old majority commits a suffix after installation.
            source.Gate.Hold(id);
            await AssignLearnerAsync(source.Originals, data.Range.Owner, "n4", "n3", token);
            var appliers = hosts.Candidate.Services.Require<ReplicaGroupAppliers>();
            await (registry, id, appliers, data.Range).WaitUntilValueAsync(
                static async (state, cancellationToken) =>
                    state.registry.TryGetLog(state.id, out var learner) && learner is FollowerLog { SnapshotPath: not null } &&
                    await learner.GetStatusAsync(cancellationToken) is
                    { Readiness: FollowerLogReadiness.Ready, MemberState: GroupMemberState.Complete } installedStatus &&
                    state.appliers.For(state.id).RangePrefix?.Image is { } image &&
                    image.Applied.Index >= installedStatus.LastAppliedIndex && image.Group == state.Range.Owner &&
                    image.Owned.AsSpan().Contains(state.Range),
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
            timing.Mark("install-snapshot");
            var suffixKey = KeyInRange(in data.Range, "suffix");
            await WriteToLeaderAsync(source.Originals, source.Native, suffixKey, token);
            source.Gate.Release();
            await (learner, status.CommitIndex, local, suffixKey).WaitUntilValueAsync(
                static async (state, cancellationToken) =>
                    (await state.learner.GetStatusAsync(cancellationToken)).CommitIndex > state.CommitIndex &&
                    string.Equals(StoredValueProbe.Text((await state.local.GetEntryAsync(new CacheKey("default", state.suffixKey), cancellationToken))?.Value), "catalog-ready", StringComparison.Ordinal),
                token);

            await VerifyCatchUpBarrierAsync(hosts, data.Range.Owner, learner, token);
            timing.Mark("catch-up");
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
                state => state.Current?.Groups?.FindPlacement(data.Range.Owner)?.Learner?.Promotion != null,
                TimeSpan.FromSeconds(20),
                TimeProvider.System,
                token);
            var placement = catalog.Current!.Groups!.FindPlacement(data.Range.Owner)!;
            _ = await Assert.That(placement.IsAssigned(nodeId)).IsTrue();
            _ = await Assert.That(placement.IsAssigned("n3")).IsFalse();
        }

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
            using var volume = await RangeVolume.OpenAsync(directory, cluster, cancellationToken);
            var store = new CatalogJoinStore(volume.DataDirectory, true);
            var identityToJoin = applicant with { Incarnation = Guid.Empty };
            var request = await store.PrepareAsync(cluster, identityToJoin, cancellationToken, 3);
            _ = await Assert.That(await CatalogPeerProbe.RespondsToPeerPingAsync(seed, material, verifier, cancellationToken)).IsFalse();

            await VerifyRefusedAsync(client, seed, request with { Node = request.Node with { NodeId = "n5" } }, cancellationToken);
            await VerifyRefusedAsync(client, seed, request with { ClusterId = Guid.NewGuid() }, cancellationToken);
            await VerifyRefusedAsync(client, seed, request with { ProtocolVersion = CatalogMembership.AdmissionVersion }, cancellationToken);
            await VerifyRefusedAsync(client, seed, request with { ProtocolVersion = request.ProtocolVersion + 1 }, cancellationToken);
            _ = await Assert.That(alternateCatalog.Current!.Membership!.Admissions.Length).IsEqualTo(3);

            var pending = await File.ReadAllBytesAsync(Path.Join(volume.DataDirectory, CatalogJoinStore.RequestName), cancellationToken);
            await CatalogPeerProbe.DiscardAdmissionReplyAsync(seed, (material, verifier), request, ObserveAdmissionAsync, cancellationToken);
            _ = await Assert.That(File.Exists(Path.Join(volume.DataDirectory, CatalogJoinStore.ReceiptName))).IsFalse();

            var persisted = await store.PrepareAsync(cluster, identityToJoin, cancellationToken, 3);
            _ = await Assert.That(persisted).IsEqualTo(request);
            var repeated = await client.JoinAsync((alternate.NodeId, alternate.InterNodeUri!), persisted, cancellationToken);
            _ = await Assert.That(repeated.Status).IsEqualTo(CatalogJoinStatus.Accepted);
            _ = await Assert.That(repeated.Admission).IsEqualTo(alternateCatalog.Current.Membership.FindReceipt(request, candidate.NodeId));
            _ = await store.CompleteAsync(repeated, cancellationToken);
            var recovered = await new CatalogJoinStore(volume.DataDirectory, true).ReadReceiptAsync(cancellationToken);
            _ = await Assert.That(recovered!.Admission).IsEqualTo(repeated.Admission);
            _ = await Assert.That((await File.ReadAllBytesAsync(Path.Join(volume.DataDirectory, CatalogJoinStore.RequestName), cancellationToken)).AsSpan().SequenceEqual(pending)).IsTrue();
            await VerifyRefusedAsync(client, seed, request with { OperationId = Guid.NewGuid(), Node = request.Node with { Incarnation = Guid.NewGuid() } }, cancellationToken);
            _ = await Assert.That(alternateCatalog.Current.Membership.Admissions.Length).IsEqualTo(4);
            _ = await Assert.That(await CatalogPeerProbe.RespondsToPeerPingAsync(seed, material, verifier, cancellationToken)).IsTrue();
            return;

            async Task ObserveAdmissionAsync(CancellationToken token)
            {
                await WriteToLeaderAsync(hosts, (peers[0].Uri, peers[1].Uri), "while-admitting{catalog}", token);
                await alternateCatalog.WaitUntilAsync(static catalog => catalog.Current?.Membership?.Contains("n4") == true, token);
            }
        }

        private static async Task VerifyRefusedAsync(
            CatalogSeedClient client,
            (string NodeId, Uri Address) seed,
            CatalogJoinRequest invalid,
            CancellationToken cancellationToken)
        {
            var refused = await client.JoinAsync(seed, invalid, cancellationToken);
            _ = await Assert.That(refused.Status).IsEqualTo(CatalogJoinStatus.Rejected);
            _ = await Assert.That(refused.Admission).IsNull();
        }
    }

    private sealed record LearnerImage(LargeReplicaImage Image, ulong Through)
    {
        internal static async Task<LearnerImage> PrepareAsync(
            (ServerApplication First, ServerApplication Second) hosts,
            (Uri First, Uri Second) addresses,
            (RangeRoute Range, string Key) placement,
            CancellationToken token)
        {
            var group = placement.Range.Owner.ToString("N");
            var original = hosts.First.Services.Require<ReplicaGroupCommitters>();
            var other = hosts.Second.Services.Require<ReplicaGroupCommitters>();
            var primary = original.FindAuthorized(group);
            var leader = primary != null ? hosts.First : hosts.Second;
            var committer = ThrowHelper.Required(primary ?? other.FindAuthorized(group), "No data group leader serves the snapshot.");

            using var channel = CreateBinaryChannel(primary != null ? addresses.First : addresses.Second);
            var tag = placement.Key;
            LargeReplicaImage image;
            try
            {
                image = await LargeReplicaImage.StoreAsync(new CacheWireClient(channel), tag, token, placement.Range);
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
            return new LearnerImage(await image.CaptureOutcomeAsync(committer.Applier, boundary, token), boundary);
        }

        internal async Task VerifyAsync(ServerApplication candidate, string group, IFollowerLog log, CancellationToken token)
        {
            _ = await Assert.That((await log.GetRetentionAsync(token)).SnapshotIndex).IsGreaterThanOrEqualTo(Through);
            await Image.VerifyAsync(candidate, group, token);
        }
    }

    private static class Rebalance
    {
        internal static RangeChange Transfer(CatalogCheckpoint state, in RangeRoute parent, Guid target)
        {
            var next = parent with { Id = Guid.NewGuid(), Owner = target, Epoch = parent.Epoch + 1 };
            return new RangeChange(Guid.NewGuid(), Guid.NewGuid(), RangeDecisionLedger.Configuration(state, parent.Owner), RangeDecisionLedger.Configuration(state, target), [parent], [next]);
        }

        internal static async Task VerifyAutomaticMoveAsync(
            (ServerApplication First, ServerApplication Second) hosts,
            CatalogHostState catalog,
            (RangeChange Change, string Key) moved,
            CacheWireClient client,
            CancellationToken token)
        {
            var reserved = await CommitPlacementAsync(hosts, state => new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, moved.Change)), token);
            var identity = RangeHandoffProof.Identity(reserved.ClusterId, moved.Change);
            _ = await Assert.That(RangeHandoffProof.Find(reserved, identity)).IsNotNull();
            await (catalog, identity).WaitUntilAsync(
                static state => RangeHandoffProof.Find(state.catalog.Current, state.identity) is { Published: > 0, Released: > 0, Aborted: false },
                TimeSpan.FromSeconds(45),
                TimeProvider.System,
                token);
            var successor = moved.Change.Successors[0];
            _ = await Assert.That(catalog.Current!.Ranges!.Routes.AsSpan().Contains(successor)).IsTrue();
            await VerifyReadAsync(client, moved.Key, token, true);
            await VerifyTopologyAsync(catalog, successor, client, token);
        }

        internal static async Task VerifyAdmittedPeerDeniedAsync(
            ServerApplication candidate, ServerApplication seed, RangeChange change, Guid cluster, CancellationToken token)
        {
            var pool = candidate.Services.Require<IServerClientPool>();
            var remote = seed.Services.Require<CatalogHostState>().LocalNodeId;
            using var lease = pool.LeaseChannel(remote, token);
            var identity = RangeHandoffProof.Identity(cluster, change);
            var request = new RangePeerFrame
            {
                Action = RangePeerAction.Append,
                Group = identity.Parent.Owner,
                Identity = identity,
                Term = 2,
                Record = new RangeTransferRecord(identity, default, RangeTransferStep.Freeze, default, 0, ReplicaTargetStageDigest.Empty),
            };
            _ = await Assert.That(request.IsRequest()).IsTrue();
            var result = lease.Client.SendAsync(PeerOperation.RangeHandoff, request, RangePeerFrame.Parser, lease.Token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(result, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.PermissionDenied);
        }

        internal static async Task VerifyPublishedGroupAsync(CatalogHostState catalog, Guid group, CancellationToken token)
        {
            await (Catalog: catalog, Group: group).WaitUntilAsync(
                static state => state.Catalog.Current?.Groups?.HasProof(state.Group) == true,
                token);
            var placement = catalog.Current!.Groups!.FindPlacement(group)!;
            _ = await Assert.That(placement.Proof!.OperationId).IsEqualTo(placement.Plan.OperationId);
            _ = await Assert.That(placement.Proof.CommitIndex).IsGreaterThan(placement.Proof.ConfigurationIndex);
        }

        private static async Task VerifyTopologyAsync(CatalogHostState catalog, RangeRoute move, CacheWireClient client, CancellationToken token)
        {
            var response = await client.ReadTopologyAsync(2, token);
            _ = await Assert.That((response.Version, response.ClusterId)).IsEqualTo((2U, catalog.Current!.ClusterId.ToString("N")));
            var range = response.Ranges.Find(range => string.Equals(range.RangeId, move.Id.ToString("N"), StringComparison.Ordinal))!;
            _ = await Assert.That((range.GroupId, range.Epoch)).IsEqualTo((move.Owner.ToString("N"), move.Epoch));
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
            var unsupported = client.ReadTopologyAsync(1, token);
            var error = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(unsupported, TimeSpan.FromSeconds(5), TimeProvider.System, token);
            _ = await Assert.That(error.StatusCode).IsEqualTo(FrameStatus.FailedPrecondition);
        }
    }

    private sealed class CandidateTiming
    {
        private long _start = Stopwatch.GetTimestamp();

        internal void Mark(string stage)
        {
            var elapsed = Stopwatch.GetElapsedTime(_start);
            Console.WriteLine($"candidate stage={stage} ms={elapsed.Ticks / TimeSpan.TicksPerMillisecond}");
            _start = Stopwatch.GetTimestamp();
        }
    }
}
