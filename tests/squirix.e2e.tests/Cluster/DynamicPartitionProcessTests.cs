using System;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies that an admitted primary kept alive behind an OS peer partition cannot return a stale value or acknowledge a write.</summary>
public sealed class DynamicPartitionProcessTests
{
    private const string Cache = "admitted-peer-partition";
    private const string MajorityNative = "confirmed-majority";
    private const string MajorityResp = "confirmed-majority-resp";
    private const string RotationNative = "confirmed-rotated-majority";
    private const string RotationResp = "confirmed-rotated-majority-resp";
    private static readonly string Key = RangeProcessKeys.Moving("partition");
    private static readonly string Absent = RangeProcessKeys.Moving("partition-absent");

    /// <summary>A higher-term original voter holds the only authority while the admitted primary's peer sockets are partitioned.</summary>
    /// <param name="replicas">The number of voters per data group.</param>
    /// <param name="token">The test cancellation token.</param>
    /// <exception cref="InvalidOperationException">The process schedule was requested outside Linux.</exception>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(160_000)]
    public Task AdmittedLeaderLosesAuthority(int replicas, CancellationToken token) =>
        OperatingSystem.IsLinux() && File.Exists("/.dockerenv")
            ? DynamicProcessTests.RunAsync(replicas, DynamicProcessTests.Scenario.AdmittedPeerPartition, token)
            : throw new InvalidOperationException("This proof requires a Linux chaos container with the peer firewall.");

    /// <summary>Verifies both data quorum boundaries through the existing private TCP listeners without OS firewall access.</summary>
    /// <param name="replicas">The number of voters per data group.</param>
    /// <param name="token">The test cancellation token.</param>
    /// <exception cref="InvalidOperationException">The Linux connection ownership probe is unavailable.</exception>
    [Test]
    [Explicit]
    [Arguments(3)]
    [Arguments(5)]
    [Timeout(160_000)]
    public Task AdmittedLeaderBehindPeerProxy(int replicas, CancellationToken token) =>
        OperatingSystem.IsLinux()
            ? DynamicProcessTests.RunAsync(replicas, DynamicProcessTests.Scenario.AdmittedProxyPartition, token)
            : throw new InvalidOperationException("This proof requires Linux TCP socket ownership observations.");

    internal static async Task VerifyAsync(
        (string Directory, Guid Cluster) deployment, DynamicProcessNode[] nodes, ServerProcess[] running, DynamicPeerRelays? relays, CancellationToken token)
    {
        var (source, epoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, Key, 1, token);
        using var candidate = new DynamicProcessNode("partition-candidate", isolatedUser: relays == null);
        relays?.Attach(candidate, token);
        await File.WriteAllBytesAsync(Path.Join(deployment.Directory, candidate.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
        await using var joined = await candidate.JoinAsync(deployment.Directory, deployment.Cluster, nodes[^1], nodes.Length, token);
        await DynamicWholeBalanceTests.RequestExpansionAsync(deployment.Directory, deployment.Cluster, nodes, candidate, token);
        var (group, moved, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(nodes[0].Uri, Key, epoch + 2, token);
        await VerifyVotersAsync(nodes, candidate, (group, moved, voters), (source, epoch));
        var former = await DynamicTopologyProbe.FindLeaderAsync(nodes[0].Uri, Key, moved, null, token);
        _ = await Assert.That(former.Endpoint).IsEqualTo(joined.Uri);
        var options = new SquirixClientOptions { ClusterRoutingEnabled = true };
        options.Endpoints.Add(nodes[0].Uri);
        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cache = await client.GetCacheAsync<string>(Cache, token);
        await cache.SetAsync(Key, "before-peer-cut", cancellationToken: token);
        await VerifyRespWritableAsync(candidate.RespUri, "before-peer-cut-resp", token);

        var original = await CaptureAsync(former.Endpoint, (group, moved, former.Term), "before-peer-cut", token);
        (Uri Endpoint, ulong Term) successor;
        int replacing;
        var network = (Ports(nodes, candidate), relays);
        await using (await BeginFaultAsync(network, candidate, joined.Id, token))
        {
            successor = await DynamicTopologyProbe.FindLeaderAsync(nodes[0].Uri, Key, moved, former.Endpoint, token);
            _ = await Assert.That(successor.Term).IsGreaterThan(former.Term);
            await cache.SetAsync(Key, MajorityNative, cancellationToken: token);
            replacing = Array.FindIndex(running, process => process.Uri == successor.Endpoint);
            _ = await Assert.That(replacing).IsGreaterThanOrEqualTo(0);
            await VerifyRespWritableAsync(nodes[replacing].RespUri, MajorityResp, token);
            await VerifyMinorityAsync((joined.Uri, candidate.RespUri), original, token);
            _ = await Assert.That((await cache.GetValueAsync(Key, token)).Value).IsEqualTo(MajorityNative);
        }

        var originalSuccessor = running[replacing];
        await DynamicJoinedFollower.WaitForCurrentCopyAsync((originalSuccessor, group, candidate.NodeId), token);
        DynamicProcessNode[] members = [.. nodes, candidate];
        var rotation = relays == null
            ? null
            : await RotateAuthorityAsync((members, [.. running, joined]), (joined.Uri, group, moved), cache, relays, token);
        var (leader, term) = rotation?.Replacement ?? successor;
        var observer = leader == joined.Uri ? originalSuccessor : DynamicProcessTests.FindProcess(running, leader);
        var values = rotation == null ? (MajorityNative, MajorityResp) : (RotationNative, RotationResp);
        var active = await CaptureAsync(leader, (group, moved, term), values.Item1, token);
        await VerifyNoQuorumAsync(members, voters, (observer, joined), (group, active), network, token);
        var recovered = await VerifyRecoveryAsync(members, (joined.Uri, group, moved), cache, values, token);
        await SaveAsync(deployment.Directory, (nodes.Length, group, moved), (former, successor, recovered), rotation, token);
    }

    private static async Task VerifyVotersAsync(
        DynamicProcessNode[] nodes,
        DynamicProcessNode candidate,
        (string Group, ulong Moved, string[] Voters) placement,
        (string Source, ulong Epoch) initial)
    {
        var (group, moved, voters) = placement;
        var (source, epoch) = initial;
        _ = await Assert.That(moved).IsEqualTo(epoch + 2);
        _ = await Assert.That(group).IsNotEqualTo(source);
        _ = await Assert.That(voters.Length).IsEqualTo(nodes.Length);
        _ = await Assert.That(Array.IndexOf(voters, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        for (var i = 1; i < nodes.Length; i++)
            _ = await Assert.That(Array.IndexOf(voters, nodes[i].NodeId)).IsGreaterThanOrEqualTo(0);
    }

    private static async Task<Rotation> RotateAuthorityAsync(
        (DynamicProcessNode[] Nodes, ServerProcess[] Processes) members,
        (Uri Inspection, string Group, ulong Epoch) placement,
        ICache<string> cache,
        DynamicPeerRelays relays,
        CancellationToken token)
    {
        var previous = await DynamicTopologyProbe.FindLeaderAsync(placement.Inspection, Key, placement.Epoch, null, token);
        var victim = Array.FindIndex(members.Nodes, node => node.Uri == previous.Endpoint);
        _ = await Assert.That(victim).IsGreaterThanOrEqualTo(0);
        _ = await Assert.That(victim).IsLessThan(members.Nodes.Length - 1);

        var node = members.Nodes[victim];
        var route = await CaptureAsync(node.Uri, (placement.Group, placement.Epoch, previous.Term), MajorityNative, token);
        await using var cut = await relays.IsolateAsync(node, members.Processes[victim].Id, token);
        var replacement = await DynamicTopologyProbe.FindLeaderAsync(placement.Inspection, Key, placement.Epoch, previous.Endpoint, token);
        _ = await Assert.That(replacement.Term).IsGreaterThan(previous.Term);
        var retained = await Eventually.SucceedsAsync(
            cache, static (current, stopping) => current.GetValueAsync(Key, stopping), TimeSpan.FromSeconds(20), [], token);
        _ = await Assert.That((retained.Found, retained.Value)).IsEqualTo((true, MajorityNative));
        await cache.SetAsync(Key, RotationNative, cancellationToken: token);
        var current = Array.Find(members.Nodes, member => member.Uri == replacement.Endpoint);
        _ = await Assert.That(current).IsNotNull();
        await VerifyRespWritableAsync(current!.RespUri, RotationResp, token);
        await VerifyMinorityAsync((node.Uri, node.RespUri), route, token);
        _ = await Assert.That((await cache.GetValueAsync(Key, token)).Value).IsEqualTo(RotationNative);
        return new Rotation(previous, replacement);
    }

    private static async Task VerifyNoQuorumAsync(
        DynamicProcessNode[] nodes,
        string[] voters,
        (ServerProcess PriorLeader, ServerProcess Admitted) live,
        (string Group, DynamicMinorityNativeProbe.VerifiedRoute Route) hint,
        (string Ports, DynamicPeerRelays? Relays) network,
        CancellationToken token)
    {
        await using var cut = await BeginFaultAsync(network, null, 0, token);
        await DynamicRouteMetrics.WaitForAuthorityLossAsync(live, hint.Group, token);
        var probed = 0;
        foreach (var node in nodes)
        {
            if (Array.IndexOf(voters, node.NodeId) < 0)
                continue;

            await VerifyMinorityAsync((node.Uri, node.RespUri), hint.Route, token);
            probed++;
        }

        _ = await Assert.That(probed).IsEqualTo(voters.Length);
    }

    private static async Task<(Uri Endpoint, ulong Term)> VerifyRecoveryAsync(
        DynamicProcessNode[] nodes,
        (Uri Inspection, string Group, ulong Epoch) expected,
        ICache<string> cache,
        (string Native, string Resp) values,
        CancellationToken token)
    {
        var read = await Eventually.SucceedsAsync(
            cache, static (current, stopping) => current.GetValueAsync(Key, stopping), TimeSpan.FromSeconds(30), [], token);
        _ = await Assert.That((read.Found, read.Value)).IsEqualTo((true, values.Native));
        _ = await Assert.That((await cache.GetValueAsync(Absent, token)).Found).IsFalse();

        var (group, epoch, _) = await DynamicTopologyProbe.ReadOwnershipAsync(expected.Inspection, Key, expected.Epoch, token);
        _ = await Assert.That((group, epoch)).IsEqualTo((expected.Group, expected.Epoch));
        var leader = await DynamicTopologyProbe.FindLeaderAsync(expected.Inspection, Key, epoch, null, token);
        var serving = Array.Find(nodes, node => node.Uri == leader.Endpoint);
        _ = await Assert.That(serving).IsNotNull();
        await using var redis = await RespSocketProbe.ConnectAsync(serving!.RespUri, token, DynamicProcessTls.CreateClientOptions());
        _ = await Assert.That(await redis.SendAsync(token, "GET", Key)).IsEqualTo(values.Resp);
        _ = await Assert.That(await redis.SendAsync(token, "GET", Absent)).IsEqualTo("$-1");
        return leader;
    }

    private static async Task<IAsyncDisposable> BeginFaultAsync(
        (string Ports, DynamicPeerRelays? Relays) network, DynamicProcessNode? victim, int pid, CancellationToken token) =>
        network.Relays == null
            ? await LinuxPeerPartition.IsolateAsync(network.Ports, victim != null, token)
            : await network.Relays.IsolateAsync(victim, pid, token);

    private static string Ports(DynamicProcessNode[] nodes, DynamicProcessNode victim)
    {
        var ports = new string[nodes.Length + 1];
        for (var index = 0; index < nodes.Length; index++)
            ports[index] = nodes[index].PeerPort.ToString(CultureInfo.InvariantCulture);
        ports[^1] = victim.PeerPort.ToString(CultureInfo.InvariantCulture);
        return string.Join(',', ports);
    }

    private static Task<DynamicMinorityNativeProbe.VerifiedRoute> CaptureAsync(
        Uri leader, (string Group, ulong Epoch, ulong Term) placement, string expected, CancellationToken token) =>
        DynamicMinorityNativeProbe.VerifiedRoute.CaptureAsync(leader, placement, Cache, [(Key, expected), (Absent, null)], token);

    private static async Task VerifyMinorityAsync((Uri Native, Uri Resp) endpoint, DynamicMinorityNativeProbe.VerifiedRoute hint, CancellationToken token)
    {
        await hint.VerifyRefusalAsync(endpoint.Native, token);
        await using var redis = await RespSocketProbe.ConnectAsync(endpoint.Resp, token, DynamicProcessTls.CreateClientOptions());
        var read = new[] { "GET", Key };
        var write = new[] { "SET", Key, "forbidden-minority-write" };
        foreach (var key in new[] { Key, Absent })
        {
            read[1] = key;
            write[1] = key;
            await VerifyRespRefusalAsync(redis.SendAsync(token, read));
            await VerifyRespRefusalAsync(redis.SendAsync(token, write));
        }
    }

    private static async Task VerifyRespWritableAsync(Uri endpoint, string value, CancellationToken token)
    {
        await using var redis = await RespSocketProbe.ConnectAsync(endpoint, token, DynamicProcessTls.CreateClientOptions());
        _ = await Assert.That(await redis.SendAsync(token, "SET", Key, value)).IsEqualTo("+OK");
        _ = await Assert.That(await redis.SendAsync(token, "GET", Key)).IsEqualTo(value);
    }

    private static async Task VerifyRespRefusalAsync(Task<string?> attempt)
    {
        var reason = await attempt;
        var routing = reason != null && (reason.StartsWith("-TRYAGAIN ", StringComparison.Ordinal) ||
            reason.StartsWith("-CLUSTERDOWN ", StringComparison.Ordinal));
        _ = await Assert.That(routing).IsTrue().Because(reason ?? "The isolated RESP node closed the connection.");
    }

    private static Task SaveAsync(
        string directory,
        (int Width, string Group, ulong Epoch) placement,
        ((Uri Endpoint, ulong Term) Victim, (Uri Endpoint, ulong Term) Successor, (Uri Endpoint, ulong Term) Recovered) fault,
        Rotation? rotation,
        CancellationToken token)
    {
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var summary = new JsonObject
        {
            ["replicas"] = placement.Width,
            ["transport"] = rotation == null ? "loopback-firewall" : "tcp-proxy",
            ["group"] = placement.Group,
            ["epoch"] = placement.Epoch,
            ["victim"] = fault.Victim.Endpoint.AbsoluteUri,
            ["victimTerm"] = fault.Victim.Term,
            ["successor"] = fault.Successor.Endpoint.AbsoluteUri,
            ["successorTerm"] = fault.Successor.Term,
            ["votersProbedWithoutQuorum"] = placement.Width,
            ["recoveredLeader"] = fault.Recovered.Endpoint.AbsoluteUri,
            ["recoveredTerm"] = fault.Recovered.Term,
        };
        if (rotation != null)
        {
            summary["rotation"] = new JsonObject
            {
                ["victim"] = rotation.Victim.Endpoint.AbsoluteUri,
                ["victimTerm"] = rotation.Victim.Term,
                ["replacement"] = rotation.Replacement.Endpoint.AbsoluteUri,
                ["replacementTerm"] = rotation.Replacement.Term,
            };
        }

        var name = string.Create(CultureInfo.InvariantCulture, $"rf{placement.Width}-admitted-peer-partition.json");
        return File.WriteAllTextAsync(Path.Join(results, name), summary.ToJsonString(), token);
    }

    private sealed record Rotation((Uri Endpoint, ulong Term) Victim, (Uri Endpoint, ulong Term) Replacement);
}
