using System;
using System.Globalization;
using System.IO;
using System.Numerics;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Server.TestKit.Replication;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Exercises the exported SDK and disk-backed dynamic nodes through real child-process listeners.</summary>
[Property("Suite", "DynamicProcess")]
[Explicit]
[ParallelLimiter<ProcessClusterLimit>]
public sealed class DynamicProcessTests
{
    /// <summary>Chooses the process schedule in the shared cluster fixture.</summary>
    internal enum Scenario
    {
        /// <summary>Loses the observed client seed and serving data leader.</summary>
        SeedAndLeaderLoss = 1,

        /// <summary>Loses the target leader after a write to a transferred range.</summary>
        JoinAndTargetLoss = 2,

        /// <summary>Removes the majority of catalog voters.</summary>
        MetadataQuorumLoss = 3,

        /// <summary>Removes the majority of data voters.</summary>
        DataQuorumLoss = 4,

        /// <summary>Checks the recorded point-operation history during handoff.</summary>
        RegisterHandoff = 5,

        /// <summary>Waits for balanced placement across all groups.</summary>
        WholeBalance = 6,

        /// <summary>Checks Redis routing and recovery after handoff.</summary>
        RespHandoff = 7,

        /// <summary>Moves a range whose data exceeds one wire message.</summary>
        LargeTransfer = 8,

        /// <summary>Replaces a metadata voter and restarts the new majority without seeds.</summary>
        MetadataReplacement = 9,

        /// <summary>Steps the admitted data leader's wall clock before killing that process.</summary>
        ExpiryClockFault = 10,

        /// <summary>Restores the joined data leader's active group after losing its local storage.</summary>
        ActiveDiskLoss = 11,

        /// <summary>Tests rejection of another manifest on a previously initialized voter.</summary>
        ConflictingGenesis = 12,

        /// <summary>Partitions the actual admitted leader's peer sockets.</summary>
        AdmittedPeerPartition = 13,

        /// <summary>Partitions the admitted primary with an unprivileged socket relay.</summary>
        AdmittedProxyPartition = 14,

        /// <summary>Restarts the original voters at two durable genesis checkpoints.</summary>
        GenesisPublication = 15,

        /// <summary>Rehearses the documented range deployment and failover.</summary>
        Documentation = 16,

        /// <summary>Balances the full hash space after preloading confirmed data.</summary>
        PopulatedWholeBalance = 17,

        /// <summary>Admits an operator-selected member.</summary>
        OperatorExpansion = 18,
    }

    /// <summary>Verifies range restoration and two elections after RF3 learner promotion.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(165_000)]
    public Task CandidateRestoresMovedRangeRf3(CancellationToken token) => RunAsync(3, Scenario.JoinAndTargetLoss, token);

    /// <summary>Verifies range restoration and two elections after RF5 learner promotion.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(165_000)]
    public Task CandidateRestoresMovedRangeRf5(CancellationToken token) => RunAsync(5, Scenario.JoinAndTargetLoss, token);

    /// <summary>Three data voters continue serving the committed map when only one of the metadata voters survives.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(140_000)]
    public Task CatalogQuorumLossFencesAdmission(CancellationToken token) => RunAsync(5, Scenario.MetadataQuorumLoss, token);

    /// <summary>A warmed client reads the confirmed value after losing its seed and serving primary in one process kill.</summary>
    /// <param name="replicaCount">The number of data members per group.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3)]
    [Arguments(4)]
    [Arguments(5)]
    [Timeout(100_000)]
    public Task ClientRecoversAfterSeedAndLeaderExit(int replicaCount, CancellationToken token) => RunAsync(replicaCount, Scenario.SeedAndLeaderLoss, token);

    /// <summary>Live catalog voters admit a node while the original data voters cannot serve a read.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(140_000)]
    public Task DataQuorumLossKeepsCatalogAdmission(CancellationToken token) => RunAsync(5, Scenario.DataQuorumLoss, token);

    /// <summary>Checks RF3 client histories during range handoff and abrupt target-leader exit.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(210_000)]
    public Task RegisterHandoffKeepsLegalHistoryRf3(CancellationToken token) => RunAsync(3, Scenario.RegisterHandoff, token);

    /// <summary>Checks RF5 client histories during range handoff and abrupt target-leader exit.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(210_000)]
    public Task RegisterHandoffKeepsLegalHistoryRf5(CancellationToken token) => RunAsync(5, Scenario.RegisterHandoff, token);

    /// <summary>Checks RF3 RESP reads and writes across range publication and leader loss.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(180_000)]
    public Task RespClientRecoversAfterRangeMoveRf3(CancellationToken token) => RunAsync(3, Scenario.RespHandoff, token);

    /// <summary>Checks RF5 RESP reads and writes across range publication and leader loss.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(180_000)]
    public Task RespClientRecoversAfterRangeMoveRf5(CancellationToken token) => RunAsync(5, Scenario.RespHandoff, token);

    internal static ServerProcess FindProcess(ServerProcess[] processes, Uri leader)
    {
        foreach (var process in processes)
        {
            if (process.Uri == leader)
                return process;
        }

        throw new InvalidOperationException("The catalog advertised a leader outside this cluster.");
    }

    internal static async ValueTask<bool> HasLocalGroupAsync(ServerProcess process, string groupId, CancellationToken token)
    {
        await using var stream = await process.HttpClient.GetStreamAsync(new Uri(process.ManagementUri, "/health/ready/details"), token);
        using var details = await JsonDocument.ParseAsync(stream, cancellationToken: token);
        foreach (var group in details.RootElement.GetProperty("replicaGroups").EnumerateArray())
        {
            if (string.Equals(group.GetProperty("groupId").GetString(), groupId, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    internal static JsonObject Resources(long memory, long disk, long cpu, long network, long flush) => new()
    {
        ["Memory"] = memory,
        ["Disk"] = disk,
        ["Cpu"] = cpu,
        ["Network"] = network,
        ["Flush"] = flush,
    };

    internal static async Task RunAsync(int replicaCount, Scenario scenario, CancellationToken token)
    {
        using var timing = new DynamicProcessTiming(scenario, replicaCount);
        using var directory = new TempDirectory("native-dynamic-process");
        await using var relays = scenario == Scenario.AdmittedProxyPartition ? new DynamicPeerRelays() : null;
        var nodes = new DynamicProcessNode[replicaCount];
        try
        {
            for (var index = 0; index < nodes.Length; index++)
            {
                var node = new DynamicProcessNode(string.Create(CultureInfo.InvariantCulture, $"n{index + 1}"), observeHandoff: scenario is Scenario.RegisterHandoff or Scenario.RespHandoff or Scenario.JoinAndTargetLoss)
                {
                    ObserveRegister = scenario == Scenario.RegisterHandoff,
                    AcceptExpansion = index < 3 && scenario is Scenario.WholeBalance or Scenario.PopulatedWholeBalance or Scenario.OperatorExpansion or Scenario.ActiveDiskLoss
                        or Scenario.RespHandoff or Scenario.Documentation or Scenario.LargeTransfer or Scenario.JoinAndTargetLoss or Scenario.RegisterHandoff
                        or Scenario.ExpiryClockFault or Scenario.AdmittedPeerPartition or Scenario.AdmittedProxyPartition,
                };
                nodes[index] = node;
                relays?.Attach(node, token);
            }

            await RunClusterAsync(directory, nodes, (scenario, relays), timing, token);
        }
        finally
        {
            foreach (var node in nodes)
                node.Dispose();
        }
    }

    internal static Task RunLargeTransferAsync(CancellationToken token) => RunAsync(3, Scenario.LargeTransfer, token);

    internal static Task RunWholeBalanceAsync(int replicas, bool populated, CancellationToken token) => RunAsync(
        replicas,
        populated ? Scenario.PopulatedWholeBalance : Scenario.WholeBalance,
        token);

    internal static async Task WriteGenesisAsync((string Directory, string Path, Guid Cluster) deployment, DynamicProcessNode[] nodes, CancellationToken token)
    {
        var voters = new JsonArray();
        var replicas = new JsonArray();
        var hosts = new JsonArray();
        for (var i = 0; i < nodes.Length; i++)
        {
            JsonNode member = nodes[i].Describe();

            // The process fixture models separate domains and deterministic resource envelopes.
            JsonNode host = new JsonObject
            {
                ["NodeId"] = nodes[i].NodeId,
                ["Incarnation"] = member["Incarnation"]!.DeepClone(),
                ["Host"] = nodes[i].NodeId,
                ["Domain"] = nodes[i].NodeId,
                ["Eligible"] = true,
                ["ReplicaLimit"] = 64,
                ["LeaderLimit"] = 32,
                ["Capacity"] = Resources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
                ["Reserved"] = Resources(0, 0, 0, 0, 0),
                ["PerReplica"] = Resources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000),
            };
            hosts.Add(host);
            (i < 3 ? voters : replicas).Add(member);
        }

        var genesis = new JsonObject
        {
            ["Version"] = 2,
            ["ClusterId"] = deployment.Cluster,
            ["Voters"] = voters,
            ["InitialGroups"] = nodes.Length,
            ["PlacementBudget"] = new JsonObject
            {
                ["Version"] = 1,
                ["ReplicaCount"] = nodes.Length,
                ["GroupLimit"] = 256,
                ["MinimumDomains"] = nodes.Length,
                ["MinimumSurvivors"] = (nodes.Length / 2) + 1,
                ["Hosts"] = hosts,
            },
        };
        if (replicas.Count > 0)
            genesis["DataMembers"] = replicas;

        await File.WriteAllTextAsync(deployment.Path, genesis.ToJsonString(), token);
        await File.WriteAllTextAsync(Path.Join(deployment.Directory, "ca.pem"), SharedClusterCertificates.ClusterAuthority.ExportCertificatePem(), token);
        foreach (var node in nodes)
            await File.WriteAllBytesAsync(Path.Join(deployment.Directory, node.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(node.NodeId), token);
    }

    private static async Task RunClusterAsync(
        string directory, DynamicProcessNode[] nodes, (Scenario Case, DynamicPeerRelays? Relays) fault, DynamicProcessTiming timing, CancellationToken token)
    {
        var clusterId = Guid.NewGuid();
        var path = Path.Join(directory, "genesis.json");
        await WriteGenesisAsync((directory, path, clusterId), nodes, token);

        if (fault.Case == Scenario.GenesisPublication)
        {
            await DynamicGenesisProcessTests.VerifyPublicationAsync((directory, clusterId, path), nodes, token);
            return;
        }

        var operation = fault.Case == Scenario.MetadataReplacement ? Guid.NewGuid() : Guid.Empty;
        var starting = StartNodes(directory, clusterId, path, nodes, operation, token);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(clusterId, nodes, starting);
            timing.Begin("metadata readiness");
            await Verification.VerifyMetadataGroupsAsync(processes, token);
            if (fault.Case is not (Scenario.JoinAndTargetLoss or Scenario.SeedAndLeaderLoss or Scenario.MetadataQuorumLoss
                or Scenario.DataQuorumLoss or Scenario.RegisterHandoff or Scenario.RespHandoff))
                timing.Begin("scenario verification");

            await (fault.Case switch
            {
                Scenario.JoinAndTargetLoss => Verification.VerifyJoinAsync(directory, clusterId, nodes, processes, timing, token),
                Scenario.SeedAndLeaderLoss => Verification.VerifyRecoveryAsync(processes, timing, token),
                Scenario.MetadataQuorumLoss => Verification.VerifyMetadataQuorumLossAsync(directory, clusterId, nodes[^1], processes, timing, token),
                Scenario.MetadataReplacement => DynamicMetadataReplacementTests.VerifyAsync((directory, clusterId, operation), nodes, processes, token),
                Scenario.DataQuorumLoss => Verification.VerifyDataQuorumLossAsync(directory, clusterId, (Nodes: nodes, Processes: processes), timing, token),
                Scenario.RegisterHandoff => DynamicRegisterHandoff.RunAsync(directory, clusterId, nodes, processes, timing, token),
                Scenario.RespHandoff => DynamicRespHandoff.RunAsync(directory, clusterId, nodes, processes, timing, token),
                Scenario.Documentation => DynamicDocumentationTests.VerifyAsync(directory, clusterId, nodes, processes, token),
                Scenario.LargeTransfer => DynamicLargeTransferTests.VerifyAsync(directory, clusterId, nodes, processes, token),
                Scenario.ExpiryClockFault => DynamicClockProcessTests.VerifyAsync(directory, clusterId, nodes, token),
                Scenario.ActiveDiskLoss => DynamicDiskProcessTests.VerifyAsync(directory, clusterId, nodes, processes, token),
                Scenario.ConflictingGenesis => DynamicGenesisProcessTests.VerifyAsync((directory, clusterId), nodes, processes, token),
                Scenario.AdmittedPeerPartition or Scenario.AdmittedProxyPartition => DynamicPartitionProcessTests.VerifyAsync(
                    (directory, clusterId),
                    nodes,
                    processes,
                    fault.Relays,
                    token),
                Scenario.OperatorExpansion => DynamicWholeBalanceTests.VerifyOperatorAsync(directory, clusterId, nodes, token),
                Scenario.WholeBalance or Scenario.PopulatedWholeBalance => DynamicWholeBalanceTests.VerifyAsync(
                    directory,
                    clusterId,
                    (nodes, processes),
                    fault.Case == Scenario.PopulatedWholeBalance,
                    token),
                _ => throw new ArgumentOutOfRangeException(nameof(fault), fault.Case, "Unknown dynamic cluster scenario."),
            });
        }
        finally
        {
            timing.Begin("cluster shutdown");
            await DynamicProcessNode.DisposeStartedAsync(starting);
        }
    }

    private static Task<ServerProcess>[] StartNodes(
        string directory, Guid clusterId, string path, DynamicProcessNode[] nodes, Guid operation, CancellationToken token)
    {
        var replacement = operation != Guid.Empty ? DynamicMetadataReplacementTests.ReplacementOptions(operation) : null;
        var starting = new Task<ServerProcess>[nodes.Length];
        for (var i = 0; i < starting.Length; i++)
            starting[i] = nodes[i].StartAsync(directory, clusterId, path, nodes.Length, token, metadataReplacement: replacement);

        return starting;
    }

    private static class Verification
    {
        private static readonly string SteadyKey = RangeProcessKeys.Retained("dynamic-join-steady");

        internal static async Task VerifyDataQuorumLossAsync(
            string directory,
            Guid clusterId,
            (DynamicProcessNode[] Nodes, ServerProcess[] Processes) cluster,
            DynamicProcessTiming timing,
            CancellationToken token)
        {
            timing.Begin("discover leaders and write baseline");
            var processes = cluster.Processes;
            var leader = await DynamicRouteMetrics.FindMetadataLeaderAsync(processes, token);
            var seed = cluster.Nodes[leader];
            var (key, _) = await DynamicTopologyProbe.FindRouteAsync(seed.Uri, processes.Length, token);
            var initial = await DynamicTopologyProbe.ReadInitialMapAsync(seed.Uri, processes.Length, token);
            var absent = initial.Companion(key);
            var (dataGroup, epoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed.Uri, key, 1, token);
            var (companionGroup, companionEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed.Uri, absent, 1, token);
            _ = await Assert.That((companionGroup, companionEpoch)).IsEqualTo((dataGroup, epoch));
            var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
            options.Endpoints.Add(seed.Uri);
            await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
            var cache = await client.GetCacheAsync<string>("dynamic-process", token);
            await cache.SetAsync(key, "before-data-loss", cancellationToken: token);

            timing.Begin("stop three data voters");
            await Task.WhenAll(processes[(leader + 1) % 3].StopAsync(token), processes[3].StopAsync(token), processes[4].StopAsync(token));
            timing.Begin("wait for loss of data authority");
            await DynamicRouteMetrics.WaitForAuthorityLossAsync((processes[leader], processes[(leader + 2) % 3]), dataGroup, token);

            // Both keys belong to the same unavailable group. Finish both attempts before checking reads or admitting a node.
            timing.Begin("reject minority overwrite and create");
            await Task.WhenAll(
                AssertWriteUnacknowledgedAsync(cache.SetAsync(key, "minority-overwrite", cancellationToken: token), token),
                AssertWriteUnacknowledgedAsync(cache.SetAsync(absent, "minority-create", cancellationToken: token), token));
            timing.Begin("reject minority read");
            var failure = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException>(cache.GetValueAsync(key, token), TimeSpan.FromSeconds(25), TimeProvider.System, token);
            _ = await Assert.That(failure.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded).IsTrue();

            timing.Begin("admit node through catalog");
            using var candidate = new DynamicProcessNode("admitted");
            await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
            await DynamicAdmissionProbe.JoinAsync(directory, clusterId, candidate, seed, processes.Length, token);
            timing.Begin("reject absent key read");
            var missing = await NodeAsyncAssert.ThrowsAsync<SquirixTransportException>(cache.GetValueAsync(absent, token), TimeSpan.FromSeconds(25), TimeProvider.System, token);
            _ = await Assert.That(missing.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded).IsTrue();

            timing.Begin("restart data voter");
            await using var restored = await cluster.Nodes[3].StartAsync(directory, clusterId, null, processes.Length, token);
            timing.Begin("recover data quorum and verify values");
            var read = await Eventually.SucceedsAsync(
                (Cache: cache, Key: key),
                static (state, stopping) => state.Cache.GetValueAsync(state.Key, stopping),
                TimeSpan.FromSeconds(20),
                [],
                token);
            _ = await Assert.That((read.Found, read.Value)).IsEqualTo((true, "before-data-loss"));
            _ = await Assert.That((await cache.GetValueAsync(absent, token)).Found).IsFalse();
        }

        internal static async Task VerifyJoinAsync(string directory, Guid clusterId, DynamicProcessNode[] nodes, ServerProcess[] processes, DynamicProcessTiming timing, CancellationToken token)
        {
            const string cacheName = "dynamic-process";
            timing.Begin("prepare writes");
            var key = RangeProcessKeys.Moving("joined-target");
            const string value = "before-candidate";
            var (sourceGroup, sourceEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, key, 1, token);
            var (steadyGroup, steadyEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, SteadyKey, 1, token);
            _ = await Assert.That(steadyGroup).IsNotEqualTo(sourceGroup);
            var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
            options.Endpoints.Add(nodes[0].Uri);
            await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
            var cache = await client.GetCacheAsync<string>(cacheName, token);
            await cache.SetAsync(key, value, cancellationToken: token);

            await using var writes = new DynamicJoinWriteProbe(cache, SteadyKey, token);
            await writes.WaitForFirstWriteAsync(token);
            var before = writes.Acknowledged;
            var replicaCount = processes.Length;
            timing.Begin("join candidate");
            using var candidate = new DynamicProcessNode("candidate");
            await File.WriteAllBytesAsync(Path.Join(directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
            await using var joined = await candidate.JoinAsync(directory, clusterId, nodes[^1], replicaCount, token);
            timing.Begin("expand and transfer range");
            await DynamicWholeBalanceTests.RequestExpansionAsync(directory, clusterId, nodes, candidate, token, sourceGroup);
            var (ownerGroup, ownerEpoch, voters) = await DynamicJoinedFollower.WaitForCutoverAsync(processes, joined, key, sourceEpoch + 2, token);
            await CheckVotersAsync(nodes, candidate, (ownerGroup, ownerEpoch, voters), (sourceGroup, sourceEpoch, replicaCount));
            timing.Begin("retire source");
            await VerifyRetirementAsync(directory, nodes[0].NodeId, processes, joined, sourceGroup, writes, token);

            timing.Begin("verify writes and direct reads");
            await CheckSteadyWritesAsync(joined, (steadyGroup, steadyEpoch), writes, before, (cache, key, value), token);
            ServerProcess[] all = [.. processes, joined];
            await DynamicRouteMetrics.VerifyDirectReadAsync(all, null, (cache, key, value), token);
            timing.Begin("target leader failover");
            var victim = await VerifyTargetLeaderLossAsync(all, (cache, cacheName, key, ownerGroup, ownerEpoch), token);
            await VerifyCandidateRestartAsync(
                (directory, clusterId),
                (nodes, processes, candidate, joined, victim),
                (cache, cacheName, key),
                (sourceGroup, sourceEpoch, ownerGroup, ownerEpoch),
                timing,
                token);
        }

        internal static async Task VerifyMetadataGroupsAsync(ServerProcess[] processes, CancellationToken token)
        {
            for (var i = 0; i < processes.Length; i++)
            {
                var process = processes[i];
                var hasMetadata = await HasLocalGroupAsync(process, "cluster-catalog", token);
                _ = await Assert.That(hasMetadata).IsEqualTo(i < 3);
            }
        }

        internal static async Task VerifyMetadataQuorumLossAsync(string directory, Guid clusterId, DynamicProcessNode seed, ServerProcess[] processes, DynamicProcessTiming timing, CancellationToken token)
        {
            timing.Begin("discover route and write baseline");
            var configuredSeed = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_SEED");
            var survivingVoter = configuredSeed == null ? 2 : (int)(BigInteger.Abs(BigInteger.Parse(configuredSeed, CultureInfo.InvariantCulture)) % 3);
            var firstVictim = (survivingVoter + 1) % 3;
            var secondVictim = (survivingVoter + 2) % 3;
            var endpoint = processes[firstVictim].Uri;
            var (key, _) = await DynamicTopologyProbe.FindRouteAsync(endpoint, processes.Length, token);
            var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
            options.Endpoints.Add(endpoint);
            await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
            var cache = await client.GetCacheAsync<string>("dynamic-process", token);
            await cache.SetAsync(key, "before-metadata-loss", cancellationToken: token);

            var schedule = string.Create(
                CultureInfo.InvariantCulture,
                $"Metadata loss seed={configuredSeed ?? "fixed"} survivingVoter={survivingVoter + 1} victims={firstVictim + 1},{secondVictim + 1}");
            await Console.Out.WriteLineAsync(schedule.AsMemory(), token);
            timing.Begin("stop catalog majority");
            await Task.WhenAll(processes[firstVictim].StopAsync(token), processes[secondVictim].StopAsync(token));
            timing.Begin("verify surviving data quorum");
            var read = await Eventually.SucceedsAsync(
                (Cache: cache, Key: key),
                static (state, stopping) => state.Cache.GetValueAsync(state.Key, stopping),
                TimeSpan.FromSeconds(25),
                [],
                token);
            _ = await Assert.That(read.Value).IsEqualTo("before-metadata-loss");
            await cache.SetAsync(key, "data-quorum-still-serving", cancellationToken: token);
            await DynamicRouteMetrics.VerifyDirectReadAsync([processes[survivingVoter], processes[3], processes[4]], null, (cache, key, "data-quorum-still-serving"), token);

            timing.Begin("reject join without catalog quorum");
            using var waiting = new DynamicProcessNode("waiting");
            await File.WriteAllBytesAsync(Path.Join(directory, waiting.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(waiting.NodeId), token);
            var refused = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(AttemptJoinAsync(), TimeSpan.FromSeconds(25), TimeProvider.System, token);
            _ = await Assert.That(refused.Message).Contains("No configured seed could reach the metadata leader", StringComparison.Ordinal);
            var disk = Path.Join(directory, waiting.NodeId, "range-data");
            _ = await Assert.That(File.Exists(Path.Join(disk, "cluster-join-request"))).IsTrue();
            _ = await Assert.That(File.Exists(Path.Join(disk, "cluster-join-receipt"))).IsFalse();
            return;

            async Task AttemptJoinAsync()
            {
                await using var unexpected = await waiting.JoinAsync(directory, clusterId, seed, processes.Length, token);
            }
        }

        internal static async Task VerifyRecoveryAsync(ServerProcess[] processes, DynamicProcessTiming timing, CancellationToken token)
        {
            timing.Begin("discover initial leader");
            var (key, leader) = await DynamicTopologyProbe.FindRouteAsync(processes[0].Uri, processes.Length, token);
            timing.Begin("warm client routes");
            var initial = FindProcess(processes, leader);
            var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
            options.Endpoints.Add(initial.Uri);
            var tls = DynamicProcessTls.CreateClientOptions();
            await using var client = await SquirixClient.ConnectAsync(options, tls, token);
            var cache = await client.GetCacheAsync<string>("dynamic-process", token);
            await cache.SetAsync(key, "confirmed", cancellationToken: token);
            await DynamicRouteMetrics.VerifyDirectReadAsync(processes, null, (cache, key, "confirmed"), token);
            var follower = processes[0] == initial ? processes[1] : processes[0];
            await using (var legacy = await SquirixClient.ConnectAsync(new SquirixClientOptions { Endpoints = { follower.Uri } }, tls, token))
            {
                var legacyCache = await legacy.GetCacheAsync<string>("dynamic-process", token);
                await DynamicRouteMetrics.VerifyLegacyForwardAsync(follower, (legacyCache, key, "confirmed"), token);
            }

            timing.Begin("stop seed leader");
            await initial.StopAsync(token);
            timing.Begin("elect leader and recover reads");
            var read = await Eventually.SucceedsAsync(
                (Cache: cache, Key: key),
                static (state, stopping) => state.Cache.GetValueAsync(state.Key, stopping),
                TimeSpan.FromSeconds(20),
                [],
                token);
            _ = await Assert.That(read.Value).IsEqualTo("confirmed");
            timing.Begin("verify direct route after election");
            await cache.SetAsync(key, "after-election", cancellationToken: token);
            await DynamicRouteMetrics.VerifyDirectReadAsync(processes, initial, (cache, key, "after-election"), token);
        }

        private static async Task AssertWriteUnacknowledgedAsync(Task write, CancellationToken token)
        {
            try
            {
                await write.WaitAsync(TimeSpan.FromSeconds(25), TimeProvider.System, token);
            }
            catch (CommitOutcomeUnknownException)
            {
                return;
            }
            catch (SquirixTransportException error) when (error.StatusCode is CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded)
            {
                return;
            }

            throw new InvalidOperationException("A minority write returned an acknowledgement.");
        }

        private static async Task CheckSteadyWritesAsync(
            ServerProcess joined,
            (string Group, ulong Epoch) steady,
            DynamicJoinWriteProbe writes,
            long before,
            (ICache<string> Cache, string Key, string Value) expected,
            CancellationToken token)
        {
            var (steadyGroup, steadyEpoch) = steady;
            var (cache, key, value) = expected;
            var (afterGroup, afterEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(joined.Uri, SteadyKey, steadyEpoch + 1, token);
            _ = await Assert.That((afterGroup, afterEpoch)).IsEqualTo((steadyGroup, steadyEpoch + 1));
            await writes.VerifyAdvancedAsync(before, token);
            var read = await Eventually.SucceedsAsync(
                (Cache: cache, Key: key),
                static (state, stopping) => state.Cache.GetValueAsync(state.Key, stopping),
                TimeSpan.FromSeconds(20),
                [],
                token);
            _ = await Assert.That(read.Value).IsEqualTo(value);
        }

        private static async Task CheckVotersAsync(
            DynamicProcessNode[] nodes,
            DynamicProcessNode candidate,
            (string Group, ulong Epoch, string[] Voters) placement,
            (string Group, ulong Epoch, int Replicas) source)
        {
            var (ownerGroup, ownerEpoch, voters) = placement;
            var (sourceGroup, sourceEpoch, replicaCount) = source;
            _ = await Assert.That(ownerEpoch).IsEqualTo(sourceEpoch + 2);
            _ = await Assert.That(Array.IndexOf(voters, nodes[0].NodeId)).IsEqualTo(-1);
            for (var i = 1; i < nodes.Length; i++)
                _ = await Assert.That(Array.IndexOf(voters, nodes[i].NodeId)).IsGreaterThanOrEqualTo(0);
            _ = await Assert.That(ownerGroup).IsNotEqualTo(sourceGroup);
            _ = await Assert.That(voters.Length).IsEqualTo(replicaCount);
            _ = await Assert.That(Array.IndexOf(voters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        }

        private static async Task VerifyRetirementAsync(
            string directory,
            string nodeId,
            ServerProcess[] processes,
            ServerProcess joined,
            string sourceGroup,
            DynamicJoinWriteProbe writes,
            CancellationToken token)
        {
            try
            {
                await (Retired: processes[^1], Group: sourceGroup).WaitUntilValueAsync(
                    static async (local, stopping) => !await HasLocalGroupAsync(local.Retired, local.Group, stopping),
                    TimeSpan.FromSeconds(12),
                    token);
            }
            catch (TimeoutException error)
            {
                var summary = await GenesisPublicationProbe.DescribeAssignmentAsync(Path.Join(directory, nodeId, "range-data"), Guid.ParseExact(sourceGroup, "N"), token);
                var ownership = await DynamicTopologyProbe.Diagnostics.ReadObservationAsync(joined.Uri, DynamicJoinedFollower.Key, token);
                await Console.Out.WriteLineAsync($"Replica retirement stalled. {summary}. {ownership}".AsMemory(), token);
                await writes.DisposeAsync();
                ServerProcess[] participants = [joined, .. processes];
                var detailsSummary = new StringBuilder(summary);
                foreach (var process in participants)
                {
                    using var response = await process.HttpClient.GetAsync(new Uri(process.ManagementUri, "/health/ready/details"), token);
                    using var details = JsonDocument.Parse(await response.Content.ReadAsStringAsync(token));
                    foreach (var group in details.RootElement.GetProperty("replicaGroups").EnumerateArray())
                    {
                        if (string.Equals(group.GetProperty("groupId").GetString(), sourceGroup, StringComparison.Ordinal))
                            _ = detailsSummary.Append(CultureInfo.CurrentCulture, $" {process.Uri} {group}");
                    }
                }

                foreach (var process in participants)
                    await process.StopAsync(token);
                foreach (var process in participants)
                    await Console.Out.WriteLineAsync((await process.ReadOutputTailAsync()).AsMemory(), token);
                throw new TimeoutException($"Replica retirement stalled. {detailsSummary}. {ownership}", error);
            }
        }

        private static async Task VerifyCandidateRestartAsync(
            (string Directory, Guid ClusterId) deployment,
            (DynamicProcessNode[] Nodes, ServerProcess[] Processes, DynamicProcessNode Candidate, ServerProcess Joined, ServerProcess Victim) cluster,
            (ICache<string> Cache, string Name, string Key) client,
            (string SourceGroup, ulong SourceEpoch, string OwnerGroup, ulong OwnerEpoch) placement,
            DynamicProcessTiming timing,
            CancellationToken token)
        {
            var (directory, clusterId) = deployment;
            var (nodes, processes, candidate, joined, victim) = cluster;
            var (cache, cacheName, key) = client;
            var (sourceGroup, sourceEpoch, ownerGroup, ownerEpoch) = placement;
            var replicaCount = processes.Length;
            timing.Begin("restore voting group");
            var index = Array.IndexOf(processes, victim);
            await using var revived = index < 0 ? null : await nodes[index].StartAsync(directory, clusterId, null, replicaCount, token);
            ServerProcess[] live = [.. processes];
            if (revived != null)
            {
                live[index] = revived;
                await joined.StopAsync(token);
            }

            // The promoted replica may have won the joint election. Establish a surviving
            // source leader before the cold restart so the candidate must catch up as a follower.
            var incumbent = await DynamicTopologyProbe.FindServingNodeAsync(live[0].Uri, DynamicJoinedFollower.Key, sourceEpoch + 1, joined.Uri, token);
            _ = await Assert.That(incumbent).IsNotEqualTo(nodes[^1].Uri);
            _ = await Assert.That((await cache.GetValueAsync(DynamicJoinedFollower.Key, token)).Found).IsFalse();
            timing.Begin("cold restart and verify candidate");
            await using var restored = await candidate.StartAsync(directory, clusterId, null, replicaCount, token);
            var (recoveredGroup, recoveredEpoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(restored.Uri, key, ownerEpoch, token);
            _ = await Assert.That((recoveredGroup, recoveredEpoch)).IsEqualTo((ownerGroup, ownerEpoch));
            await DynamicJoinedFollower.VerifyAsync((directory, clusterId), (nodes, live, candidate, restored), (cache, cacheName, sourceGroup), token);
        }

        private static async Task<ServerProcess> VerifyTargetLeaderLossAsync(
            ServerProcess[] processes,
            (ICache<string> Cache, string Namespace, string Key, string Group, ulong Epoch) transfer,
            CancellationToken token)
        {
            const string overwrite = "after-activation";
            await transfer.Cache.SetAsync(transfer.Key, overwrite, cancellationToken: token);
            var (leader, term) = await DynamicTopologyProbe.FindLeaderAsync(processes[^1].Uri, transfer.Key, transfer.Epoch, null, token);
            var missing = RangeProcessKeys.Moving("joined-absent");
            var before = await DynamicMinorityNativeProbe.VerifiedRoute.CaptureAsync(
                leader,
                (transfer.Group, transfer.Epoch, term),
                transfer.Namespace,
                [(transfer.Key, overwrite), (missing, null)],
                token);
            var failed = FindProcess(processes, leader);
            await failed.StopAsync(token);

            var survivor = processes[0] == failed ? processes[1] : processes[0];
            var newLeader = await DynamicTopologyProbe.FindServingNodeAsync(survivor.Uri, transfer.Key, transfer.Epoch, leader, token);
            _ = await Assert.That(newLeader).IsNotEqualTo(leader);
            var recovered = await Eventually.SucceedsAsync(
                transfer,
                static (state, stopping) => state.Cache.GetValueAsync(state.Key, stopping),
                TimeSpan.FromSeconds(25),
                [],
                token);
            _ = await Assert.That(recovered.Value).IsEqualTo(overwrite);
            await before.VerifyRefusalAsync(newLeader, token);
            _ = await Assert.That((await transfer.Cache.GetValueAsync(transfer.Key, token)).Value).IsEqualTo(overwrite);
            _ = await Assert.That((await transfer.Cache.GetValueAsync(missing, token)).Found).IsFalse();
            await transfer.Cache.SetAsync(transfer.Key, "after-target-election", cancellationToken: token);
            await DynamicRouteMetrics.VerifyDirectReadAsync(processes, failed, (transfer.Cache, transfer.Key, "after-target-election"), token);
            return failed;
        }
    }
}
