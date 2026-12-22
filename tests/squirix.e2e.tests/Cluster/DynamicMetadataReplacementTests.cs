using System;
using System.IO;
using System.Net;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cluster;

/// <summary>Runs the public host's metadata replacement and seedless recovery with independent OS processes.</summary>
// Each case starts a full cluster of OS processes with independent election and startup deadlines.
[NotInParallel]
[Property("Suite", "Smoke")]
public sealed class DynamicMetadataReplacementTests
{
    private const int Replicas = 3;
    private const string CatalogGroup = "cluster-catalog";
    private const string Candidate = "metadata-candidate";

    /// <summary>With only one original metadata voter alive the replacement admits peers before and after their abrupt restart.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Timeout(155_000)]
    public Task ReplacedMetadataVoterKeepsAdmission(CancellationToken token) =>
        DynamicProcessTests.RunAsync(Replicas, DynamicProcessTests.Scenario.MetadataReplacement, token);

    internal static JsonObject ReplacementOptions(Guid operation) => new()
    {
        ["OperationId"] = operation,
        ["CandidateNodeId"] = Candidate,
        ["ReplacedNodeId"] = "n3",
    };

    internal static async Task VerifyAsync(
        (string Directory, Guid Cluster, Guid Operation) settings, DynamicProcessNode[] original, ServerProcess[] processes, CancellationToken token)
    {
        var (directory, cluster, operation) = settings;
        using var candidate = new DynamicProcessNode(Candidate);
        await WriteCertificateAsync(directory, candidate, token);
        await using var joined = await JoinAfterSeedReconnectAsync((directory, cluster), candidate, original[0], token);
        await DynamicAdmissionProbe.VerifyReceiptAsync(directory, cluster, candidate.NodeId, Replicas, token);
        await (Candidate: joined, Replaced: processes[2]).WaitUntilValueAsync(
            static async (live, stopping) =>
                await DynamicProcessTests.HasLocalGroupAsync(live.Candidate, CatalogGroup, stopping) &&
                !await DynamicProcessTests.HasLocalGroupAsync(live.Replaced, CatalogGroup, stopping),
            TimeSpan.FromSeconds(55),
            token);

        await Task.WhenAll(processes[1].StopAsync(token), processes[2].StopAsync(token));
        var voters = (Original: original[0], Candidate: candidate);
        var before = await VerifyAdmissionAsync((directory, cluster), voters, [processes[0], joined], "metadata-first-admission", token);
        await Task.WhenAll(processes[0].StopAsync(token), joined.StopAsync(token));

        await using var originalRestored = await original[0].StartAsync(directory, cluster, null, Replicas, token);
        await using var candidateRestored = await candidate.StartAsync(directory, cluster, null, Replicas, token);
        await DynamicAdmissionProbe.VerifyReceiptAsync(directory, cluster, candidate.NodeId, Replicas, token);
        var after = await VerifyAdmissionAsync((directory, cluster), voters, [originalRestored, candidateRestored], "metadata-restored-admission", token);
        await WriteEvidenceAsync((cluster, operation), (before, after), token);
    }

    private static async Task<ServerProcess> JoinAfterSeedReconnectAsync(
        (string Directory, Guid Cluster) settings, DynamicProcessNode candidate, DynamicProcessNode seed, CancellationToken token)
    {
        await using var relay = TcpPartitionProxy.StartListening(new IPEndPoint(IPAddress.Loopback, seed.PeerPort), token);
        await relay.PartitionAsync();
        var advertised = new UriBuilder(seed.PeerUri) { Port = relay.ListenEndPoint.Port }.Uri;
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token);
        var joining = candidate.JoinAsync(settings.Directory, settings.Cluster, (seed.NodeId, advertised), Replicas, attempt.Token);
        try
        {
            await relay.WaitUntilAsync(static proxy => proxy.RefusedConnections > 0, attempt.Token);
            var request = Path.Join(settings.Directory, candidate.NodeId, "range-data", "cluster-join-request");
            var original = await File.ReadAllBytesAsync(request, attempt.Token);
            relay.Heal();
            var admitted = await joining;
            var retained = await File.ReadAllBytesAsync(request, attempt.Token);
            _ = await Assert.That(original.AsSpan().SequenceEqual(retained)).IsTrue();
            _ = await Assert.That(relay.AcceptedConnections).IsGreaterThanOrEqualTo(1L);
            return admitted;
        }
        catch
        {
            await attempt.CancelAsync();
            if (joining.IsCompletedSuccessfully)
                await (await joining).DisposeAsync();

            throw;
        }
    }

    private static async Task<string> VerifyAdmissionAsync(
        (string Directory, Guid Cluster) settings,
        (DynamicProcessNode Original, DynamicProcessNode Candidate) voters,
        ServerProcess[] processes,
        string nodeId,
        CancellationToken token)
    {
        var lead = await DynamicRouteMetrics.FindMetadataLeaderAsync(processes, token);
        var seed = lead == 0 ? voters.Candidate : voters.Original;
        using var applicant = new DynamicProcessNode(nodeId);
        await WriteCertificateAsync(settings.Directory, applicant, token);
        await DynamicAdmissionProbe.JoinAsync(settings.Directory, settings.Cluster, applicant, seed, Replicas, token);
        _ = await Assert.That(await DynamicProcessTests.HasLocalGroupAsync(processes[1], CatalogGroup, token)).IsTrue();
        return lead == 0 ? voters.Original.NodeId : voters.Candidate.NodeId;
    }

    private static Task WriteCertificateAsync(string directory, DynamicProcessNode node, CancellationToken token) =>
        File.WriteAllBytesAsync(Path.Join(directory, node.NodeId + ".pfx"), SharedClusterCertificates.GetNodePfx(node.NodeId), token);

    private static async Task WriteEvidenceAsync((Guid Cluster, Guid Operation) identity, (string Before, string After) leaders, CancellationToken token)
    {
        var document = new JsonObject
        {
            ["cluster"] = identity.Cluster,
            ["operationId"] = identity.Operation,
            ["retiredVoter"] = "n3",
            ["replacement"] = Candidate,
            ["admissionLeaderBeforeRestart"] = leaders.Before,
            ["admissionLeaderAfterRestart"] = leaders.After,
            ["liveVotersAtAdmission"] = new JsonArray("n1", Candidate),
        };
        var serialized = document.ToJsonString();
        await Console.Out.WriteLineAsync(serialized.AsMemory(), token);
        if (Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") is { Length: > 0 } results)
        {
            _ = Directory.CreateDirectory(results);
            await File.WriteAllTextAsync(Path.Join(results, "rf3-metadata-replacement.json"), serialized, token);
        }
    }
}
