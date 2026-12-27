using System;
using System.Collections.Generic;
using System.IO;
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
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.Serialization.Wire;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Support.NodeIntegrationTestBase;

namespace Squirix.Server.IntegrationTests.Support;

/// <summary>Hosts catalog voters and coordinates admission and placement for integration scenarios.</summary>
internal static class CatalogTestHost
{
    internal static async Task AssignLearnerAsync((ServerApplication First, ServerApplication Second) hosts, Guid group, string candidate, string replaced, CancellationToken token)
    {
        var plan = new CatalogLearnerPlan(Guid.NewGuid(), group, candidate, replaced);
        var result = await CommitPlacementAsync(
            hosts,
            state => new CatalogLogCommand(CatalogLogCommand.RangeVersion, state.ClusterId, 0, 0, CatalogOperation.AssignLearner, null, null, null, Learner: plan),
            token);

        _ = await Assert.That(result.Groups!.FindPlacement(group)!.Learner!.Plan).IsEqualTo(plan);
    }

    internal static async Task<CatalogCheckpoint> CommitPlacementAsync(
        (ServerApplication First, ServerApplication Second) hosts,
        Func<CatalogCheckpoint, CatalogLogCommand> command,
        CancellationToken token)
    {
        ReplicaGroupCommitter? metadata = null;
        await hosts.WaitUntilAsync(
            pair =>
            {
                metadata = CatalogLeader(pair).Leader;
                return metadata != null;
            },
            token);

        var leader = metadata!;
        var published = await leader.CommitCatalogAsync(command(leader.Applier.Catalog!.Current!), token);
        var first = hosts.First.Services.Require<CatalogHostState>();
        var second = hosts.Second.Services.Require<CatalogHostState>();
        await (first, second, published.Revision).WaitUntilAsync(
            static state => state.first.Current?.Revision >= state.Revision && state.second.Current?.Revision >= state.Revision,
            token);
        return published;
    }

    internal static SetEntryAsyncRequest CreateWrite(string key) => new()
    {
        OperationId = RpcOperationIdentity.New(),
        CacheName = "default",
        Key = key,
        Entry = new NodeCacheEntry<object?> { Value = "catalog-ready", Version = 1 }.MapToWire(),
    };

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
                    Foreground = new RangeForegroundBudget(100000000, 0, 100000, 1000),
                };
                return new CatalogLogCommand(
                    CatalogLogCommand.RangeVersion,
                    state.ClusterId,
                    0,
                    0,
                    CatalogOperation.Range,
                    null,
                    null,
                    null,
                    Range: new RangeCatalogCommand(RangeCatalogAction.EnrollHost, state.Revision, Host: host));
            },
            token);
        var enrolled = result.Ranges!.Metadata.Budget!.Hosts[^1];
        _ = await Assert.That((enrolled.NodeId, enrolled.EnrolledAt)).IsEqualTo((node, result.Revision));
    }

    internal static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    internal static bool IsNoLeader(ServerCallException exception) => exception.StatusCode == FrameStatus.Unavailable &&
                                                                      string.Equals(exception.Message, ServerOpContract.NoLeaderAuthorityDetail, StringComparison.Ordinal);

    internal static SquirixServerPeerOptions JoinSeed(ServerPeer peer) => new() { NodeId = peer.NodeId, Uri = peer.InterNodeUri! };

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

    internal static Task<ServerApplication> StartVoterAsync(
        ClusterIdentity identity,
        (ClusterNode Node, ServerPeer[] Peers) members,
        string? path,
        string directory,
        CancellationToken cancellationToken,
        (SquirixServerJoinOptions? Settings, Guid Cluster)? joining = null,
        (Uri? Resp, SquirixServerMetadataReplacementOptions? Replacement, TimeProvider? Clock, Action<TestServiceCollection>? Services) configuration = default) =>
        VoterHost.StartDataVoterAsync(
            identity,
            (members.Node, members.Peers, 3),
            path,
            directory,
            cancellationToken,
            joining,
            (configuration.Resp, configuration.Replacement, configuration.Clock, configuration.Services, null));

    internal static async Task VerifyCatchUpBarrierAsync((ServerApplication Source, ServerApplication Candidate) hosts, Guid groupId, IFollowerLog learner, CancellationToken token)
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
        Guid? expectedId = candidate;
        var cluster = first.Genesis.Manifest.ClusterId;
        var operation = plan.OperationId;
        _ = await Assert.That(await DeclareAsync(hosts, cluster, operation, "n4", ["n4", "n1", "n2"], cancellationToken)).IsEqualTo(expectedId);
        _ = await Assert.That(await DeclareAsync(hosts, cluster, operation, "n4", ["n1", "n2", "n4"], cancellationToken)).IsEqualTo(expectedId);
        _ = await Assert.That(await DeclareAsync(hosts, cluster, operation, "n1", ["n1", "n2", "n4"], cancellationToken)).IsNull();
        _ = await Assert.That(await DeclareAsync(hosts, Guid.NewGuid(), operation, "n4", ["n1", "n2", "n4"], cancellationToken)).IsNull();

        // The catalog leader can be n3, which has no local log for the n1/n2/n4 placement.
        var firstGroups = (dataVoters?.First ?? hosts.First).Services.Require<ReplicaGroupRegistry>();
        var secondGroups = (dataVoters?.Second ?? hosts.Second).Services.Require<ReplicaGroupRegistry>();
        var joinedGroups = dataVoters?.Joined.Services.Require<ReplicaGroupRegistry>();
        var storageId = candidate.ToString("N");
        await (first, second, candidate, firstGroups, secondGroups, joinedGroups, storageId).WaitUntilAsync(
            static state => state.first.Current?.Groups?.FindPlan(state.candidate) != null && state.second.Current?.Groups?.FindPlan(state.candidate) != null &&
                            state.firstGroups.TryGetLog(state.storageId, out _) && state.secondGroups.TryGetLog(state.storageId, out _) &&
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

    internal static Task VerifyReadAsync(CacheWireClient client, string key, CancellationToken token, bool waitForCutover = false) =>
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
                catch (ServerCallException exception) when (IsNoLeader(exception) || (state.WaitForCutover && exception.StatusCode == FrameStatus.Unavailable &&
                                                                                      string.Equals(
                                                                                          exception.Message,
                                                                                          ServerOpContract.SlotTransferInProgressDetail,
                                                                                          StringComparison.Ordinal)))
                {
                    return false;
                }
            },
            token);

    internal static async Task VerifyWriteAsync(CacheWireClient client, string key, CancellationToken cancellationToken)
    {
        await (Client: client, Request: CreateWrite(key)).WaitUntilValueAsync(static (state, token) => TryWriteAsync(state.Client, state.Request, token), cancellationToken);
        await VerifyReadAsync(client, key, cancellationToken);
    }

    internal static CatalogNodeIdentity Voter(ServerPeer peer, int disk) => new(
        peer.NodeId,
        Id(disk),
        peer.InterNodeUri!,
        peer.Uri,
        new UriBuilder("rediss", peer.Uri.Host, ListenPortPool.IntegrationTests.AllocatePort()).Uri);

    internal static async Task WriteToLeaderAsync(
        (ServerApplication First, ServerApplication Second) hosts,
        (Uri First, Uri Second) native,
        string key,
        CancellationToken cancellationToken,
        SetEntryAsyncRequest? prepared = null)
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

    private static (ServerApplication Host, ReplicaGroupCommitter? Leader) CatalogLeader((ServerApplication First, ServerApplication Second) hosts)
    {
        var first = hosts.First.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId);
        return first != null ? (hosts.First, first) : (hosts.Second, hosts.Second.Services.Require<ReplicaGroupCommitters>().FindAuthorized(CatalogLogCommand.GroupId));
    }

    private static async Task<Guid?> DeclareAsync(
        (ServerApplication First, ServerApplication Second) hosts,
        Guid cluster,
        Guid operation,
        string preferred,
        string[] voters,
        CancellationToken token)
    {
        Guid? result = null;
        await hosts.WaitUntilValueAsync(
            async (pair, cancellation) =>
            {
                var (host, leader) = CatalogLeader(pair);
                if (leader?.Tenure is not { Authorized: true } tenure)
                    return false;

                try
                {
                    result = await PlacementWorker(host).DeclareGroupAsync(cluster, operation, preferred, voters, cancellation);
                    return true;
                }
                catch (InvalidOperationException exception) when (
                    string.Equals(exception.Message, "Placement controls require the current catalog leader.", StringComparison.Ordinal) &&
                    (!tenure.Authorized || !ReferenceEquals(leader.Tenure, tenure)))
                {
                    // The read fence refused the command before append. Never retry an unknown commit here.
                    return false;
                }
            },
            token);
        return result;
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

    internal static class VoterHost
    {
        internal static async Task<ServerApplication> StartBoundVoterAsync(
            ClusterIdentity identity,
            (ClusterNode Node, ServerPeer[] Peers, int Replicas, int? RestoredPort) members,
            (string? Path, string Directory) paths,
            CancellationToken cancellationToken,
            (SquirixServerJoinOptions? Settings, Guid Cluster)? joining = null,
            (Uri? Resp, SquirixServerMetadataReplacementOptions? Replacement, TimeProvider? Clock, Action<TestServiceCollection>? Services, int? RebalanceConcurrency)
                configuration = default,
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
                application,
                static (node, token) => ServerHostingComposition.OpenStorageAsync(node.Services, token),
                cancellationToken);
            return application;
        }

        internal static Task<ServerApplication> StartDataVoterAsync(
            ClusterIdentity identity,
            (ClusterNode Node, ServerPeer[] Peers, int Replicas) members,
            string? path,
            string directory,
            CancellationToken cancellationToken,
            (SquirixServerJoinOptions? Settings, Guid Cluster)? joining = null,
            (Uri? Resp, SquirixServerMetadataReplacementOptions? Replacement, TimeProvider? Clock, Action<TestServiceCollection>? Services, int? RebalanceConcurrency)
                configuration = default) => StartBoundVoterAsync(
            identity,
            (members.Node, members.Peers, members.Replicas, null),
            (path, directory),
            cancellationToken,
            joining,
            configuration);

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
    }

    internal sealed class LearnerProofGate
    {
        private string? _group;

        internal void Bind(TestServiceCollection services) => _ = services.RemoveAll<IReplicaBootstrapGateway>()
                                                                          .AddSingleton<IReplicaBootstrapGateway>(sp => new Gateway(
                                                                               this,
                                                                               new ReplicaBootstrapRpcGateway(sp.Require<IServerClientPool>())));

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
}
