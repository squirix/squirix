using System;
using System.Globalization;
using System.IO;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Composition;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.IntegrationTests.Support.CatalogTestHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercises the administration boundary on independent catalogs.</summary>
public sealed class ClusterCommandHttpTests : NodeIntegrationTestBase
{
    private const string Pause = "placement/pause";
    private readonly TaskCompletionSource _admitted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _waiting;

    /// <summary>Only a scoped administrator can commit the same edit as an embedded caller.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Timeout(90_000)]
    public async Task MatchesEmbeddedCommand(CancellationToken token)
    {
        var embedded = await ExerciseAsync(false, token);
        var remote = await ExerciseAsync(true, token);
        _ = await Assert.That(remote).IsEqualTo(embedded);
    }

    private static async Task VerifyAuditAsync(RecordingLoggerProvider logs, string correlation)
    {
        var applied = false;
        var denied = false;
        foreach (var entry in logs.Snapshot())
        {
            if (entry.EventId is not (3050 or 3051))
                continue;

            _ = await Assert.That(entry.Message.Contains("secret", StringComparison.Ordinal)).IsFalse();
            denied |= entry.Message.Contains("denied", StringComparison.Ordinal);
            applied |= entry.Message.Contains(correlation, StringComparison.Ordinal) && entry.Message.Contains(Id(701).ToString("D"), StringComparison.Ordinal);
        }

        _ = await Assert.That(applied && denied).IsTrue();
    }

    private async Task<(ulong Catalog, ulong Policy)> ExerciseAsync(bool remote, CancellationToken token)
    {
        using var logs = new RecordingLoggerProvider();
        void Configure(TestServiceCollection services)
        {
            logs.Register(services);
            if (remote)
                _ = services.AddSingleton<ClusterCommandAuthorizer>(AuthorizeAsync);
        }

        ClusterNode[] nodes = [new("n1", GetNextHttpUri()), new("n2", GetNextHttpUri()), new("n3", GetNextHttpUri())];
        ClusterIdentity? identity = null;
        var peers = ClusterIdentity.CreatePeers(nodes, ref identity);
        using var owned = identity!;
        var manifest = RangeHostingManifest.Create(Id(501), [Voter(peers[0], 1), Voter(peers[1], 2), Voter(peers[2], 3)]) with { EnableLeadershipTransfers = true, EnablePlacementEvaluations = true };
        using var root = new TempDirectory("management-view");
        var path = Path.Join(root, "genesis.json");
        try
        {
            await File.WriteAllBytesAsync(path, JsonSerializer.SerializeToUtf8Bytes(manifest, CatalogGenesisJsonContext.Default.GenesisManifest), token);
            var first = await StartVoterAsync(owned, (nodes[0], peers), path, Path.Join(root, "a"), token, configuration: (null, null, null, Configure));
            await using var firstHandle = new SquirixServer.ApplicationHandle(first);
            await using var a = new SquirixServer(firstHandle);
            var second = await StartVoterAsync(owned, (nodes[1], peers), path, Path.Join(root, "b"), token, configuration: (null, null, null, Configure));
            await using var secondHandle = new SquirixServer.ApplicationHandle(second);
            await using var b = new SquirixServer(secondHandle);
            var left = a.Cluster;
            var catalog = first.Services.Require<CatalogHostState>();
            await catalog.WaitUntilAsync(static state => state.Current?.Ranges is { Revision: > 0 }, TimeSpan.FromSeconds(40), TimeProvider.System, token);
            await second.Services.Require<CatalogHostState>().WaitUntilAsync(
                static state => state.Current?.Ranges is { Revision: > 0 },
                TimeSpan.FromSeconds(40),
                TimeProvider.System,
                token);
            var confirmed = await left.GetTopologyAsync(new ClusterTopologyQuery { RequireCatalogQuorum = true }, token);
            var (leader, follower) = confirmed.IsSuccess ? (a, b) : (b, a);
            return await ExecuteAsync(leader, follower, remote, logs, manifest, token);
        }
        finally
        {
            CatalogListenPorts.Return(ListenPortPool.IntegrationTests, nodes, manifest.Voters);
        }
    }

    private async Task<(ulong Catalog, ulong Policy)> ExecuteAsync(
        SquirixServer leader,
        SquirixServer follower,
        bool remote,
        RecordingLoggerProvider logs,
        GenesisManifest manifest,
        CancellationToken token)
    {
        var current = await leader.ReadPlacementAsync(token);
        await VerifyTransferAsync(leader, manifest, remote, token);
        var request = new PauseRebalancingRequest
        {
            ClusterId = current.ClusterId,
            ExpectedCatalogRevision = current.CatalogRevision,
            ExpectedPolicyRevision = current.PolicyRevision,
        };
        var body = JsonSerializer.Serialize(request, ClusterCommandJson.Default.PauseRebalancingRequest);
        var uri = leader.ManagementUri;
        string? revision;
        if (remote)
        {
            await VerifyDenialsAsync(uri, body, token);
            await VerifySchemasAsync(uri, token);
            var denied = await SendAsync(follower.ManagementUri, Pause, body, "admin-secret", HttpStatusCode.Conflict, token);
            _ = await Assert.That(denied.GetProperty("code").GetString()).IsEqualTo("notCatalogLeader");
            var result = await SendAsync(uri, Pause, body.PadRight(16384), "admin-secret", HttpStatusCode.OK, token);
            _ = await Assert.That(result.GetProperty("code").GetString()).IsEqualTo("applied");
            revision = result.GetProperty("changeRevision").GetString();
            await VerifyAuditAsync(logs, result.GetProperty("correlationId").GetString()!);
        }
        else
        {
            _ = await SendAsync(uri, Pause, body, "admin-secret", HttpStatusCode.NotFound, token);
            var result = await leader.Cluster.PauseRebalancingAsync(request, token);
            _ = await Assert.That(result.Code).IsEqualTo(ClusterCommandCode.Applied);
            revision = result.ChangeRevision?.ToString(CultureInfo.InvariantCulture);
        }

        var after = await leader.ReadPlacementAsync(token);
        _ = await Assert.That(revision).IsEqualTo(after.PolicyRevision.ToString(CultureInfo.InvariantCulture));
        _ = await Assert.That(after.Paused).IsTrue();
        await VerifyRebalanceAsync(leader, remote, token);
        if (remote)
            await DeclareAsync(uri, manifest, token);

        return (after.CatalogRevision, after.PolicyRevision);
    }

    private async Task VerifyRebalanceAsync(SquirixServer leader, bool remote, CancellationToken token)
    {
        const string path = "placement/evaluations";
        var policy = await leader.ReadPlacementAsync(token);
        var request = new RebalanceRequest
        {
            ClusterId = policy.ClusterId,
            OperationId = Id(936),
            ExpectedCatalogRevision = policy.CatalogRevision,
            ExpectedPolicyRevision = policy.PolicyRevision,
        };
        _ = await Assert.That(leader.Cluster.Capabilities.SupportsRebalance).IsTrue();
        var body = JsonSerializer.Serialize(request, ClusterCommandJson.Default.RebalanceRequest);
        string reference;
        if (remote)
        {
            _ = await SendAsync(leader.ManagementUri, path, body, null, HttpStatusCode.Unauthorized, token);
            _ = await SendAsync(leader.ManagementUri, path, body, "pause-only", HttpStatusCode.Forbidden, token);
            var result = await SendAsync(leader.ManagementUri, path, body, "admin-secret", HttpStatusCode.Accepted, token);
            reference = result.GetProperty("operationRef").GetString()!;
        }
        else
        {
            var race = await Task.WhenAll(leader.Cluster.RebalanceAsync(request, token), leader.Cluster.RebalanceAsync(request, token));
            _ = await Assert.That(race[0].Code).IsEqualTo(ClusterCommandCode.Accepted);
            reference = race[0].Operation!.OperationRef;
            _ = await Assert.That(race[1].Operation!.OperationRef).IsEqualTo(reference);
        }

        var query = new ClusterOperationQuery { OperationRef = reference, RequireCatalogQuorum = true };
        await (leader, query).WaitUntilValueAsync(
            static async (s, ct) => (await s.leader.Cluster.GetOperationAsync(s.query, ct)).Operation?.TerminalRevision != null,
            TimeSpan.FromSeconds(20),
            token);
        var retry = await leader.Cluster.RebalanceAsync(request, token);
        _ = await Assert.That(retry.Code).IsEqualTo(ClusterCommandCode.Blocked);
        _ = await Assert.That(retry.Operation!.OperationRef).IsEqualTo(reference);
        _ = await Assert.That(retry.Operation.Reason).IsEqualTo("Paused");
        _ = await Assert.That(retry.Operation.Placement).IsNull();
        if (remote)
        {
            var repeated = await SendAsync(leader.ManagementUri, path, body, "admin-secret", HttpStatusCode.Accepted, token);
            _ = await Assert.That(repeated.GetProperty("operationRef").GetString()).IsEqualTo(reference);
            _ = await Assert.That(repeated.GetProperty("operation").GetProperty("reason").GetString()).IsEqualTo("Paused");
        }
    }

    private async Task VerifyTransferAsync(SquirixServer leader, GenesisManifest manifest, bool remote, CancellationToken token)
    {
        const string path = "leadership-transfers";
        var request = new TransferLeadershipRequest
        {
            ClusterId = manifest.ClusterId,
            GroupId = Id(933),
            OperationId = Id(934),
            Target = new ClusterNodeReference { NodeId = manifest.Voters[1].NodeId, Incarnation = manifest.Voters[1].Incarnation },
            ExpectedTerm = 1,
            ExpectedVotingConfigurationIndex = 1,
        };
        _ = await Assert.That(leader.Cluster.Capabilities.SupportsLeadershipTransfer).IsTrue();
        var result = await leader.Cluster.TransferLeadershipAsync(request, token);
        _ = await Assert.That(result.Code).IsEqualTo(ClusterCommandCode.ChangeRefused);
        if (!remote)
            return;

        var body = JsonSerializer.Serialize(request, ClusterCommandJson.Default.TransferLeadershipRequest);
        _ = await SendAsync(leader.ManagementUri, path, body, null, HttpStatusCode.Unauthorized, token);
        _ = await SendAsync(leader.ManagementUri, path, body, "pause-only", HttpStatusCode.Forbidden, token);
        var refused = await SendAsync(leader.ManagementUri, path, body, "admin-secret", HttpStatusCode.UnprocessableEntity, token);
        _ = await Assert.That(refused.GetProperty("code").GetString()).IsEqualTo("changeRefused");
    }

    private async Task DeclareAsync(Uri uri, GenesisManifest manifest, CancellationToken token)
    {
        ClusterNodeReference Node(int i)
        {
            return new() { NodeId = manifest.Voters[i].NodeId, Incarnation = manifest.Voters[i].Incarnation };
        }

        var request = new DeclareGroupRequest
        {
            ClusterId = manifest.ClusterId,
            OperationId = Id(901),
            PreferredLeaderId = "n1",
            Voters = [Node(0), Node(1), Node(2)],
        };
        var body = JsonSerializer.Serialize(request, ClusterCommandJson.Default.DeclareGroupRequest);
        var result = await SendAsync(uri, "groups", body, "admin-secret", HttpStatusCode.Accepted, token);
        _ = await Assert.That(result.GetProperty("outcome").GetString()).IsEqualTo("accepted");
    }

    private async Task VerifySchemasAsync(Uri uri, CancellationToken token)
    {
        const string budget = """
            {"memoryBytes":"50","diskBytes":"10","cpuTicksPerSecond":"30","networkBytesPerSecond":"10","flushDurationTicks":"10"}
            """;
        var id = Id(502);
        var node = $$"""{"nodeId":"n1","incarnation":"{{id}}"}""";
        var enrollment = "{" +
            $$""" "clusterId":"{{id}}","expectedCatalogRevision":"1","nodeId":"n1","incarnation":"{{id}}","admissionId":"{{id}}", """ +
            """ "hostId":"a","failureDomain":"west","maxReplicas":3,"maxPreferredLeaders":1, """ +
            $$""" "capacity":{{budget}},"reservedResources":{{budget}},"replicaDemand":{{budget}}, """ +
            """ "foregroundBudget":{"baselineP99LatencyTicks":"1","baselineRequestsPerSecond":"1","diskWriteBytesPerSecond":"10","reservedDiskWriteBytesPerSecond":"1"} """ +
            "}";
        var policy = "{" +
            $$""" "clusterId":"{{id}}","expectedCatalogRevision":"1","expectedPolicyRevision":"1","maxConcurrentTransfers":2, """ +
            """ "lowThresholdBasisPoints":1000,"highThresholdBasisPoints":9000,"isPaused":true,"isObserveOnly":false, """ +
            """ "allowsLeaderTransfers":true,"allowsReplicaMoves":false,"allowsRangeTransfers":false,"allowsRangeSplits":false,"allowsRangeMerges":false """ +
            "}";
        var move = "{" +
            $$""" "clusterId":"{{id}}","operationId":"{{id}}","expectedCatalogRevision":"1","groupId":"{{id}}", """ +
            $$""" "target":{{node}},"admissionId":"{{id}}","replacedVoter":{{node}} """ +
            "}";
        var revisions = $$"""{"clusterId":"{{id}}","expectedCatalogRevision":"1","expectedPolicyRevision":"1"}""";
        var expansion = revisions.Insert(1, "\"targetGroupId\":\"" + id.ToString("D") + "\",");
        var removal = $$"""{"clusterId":"{{id}}","operationId":"{{id}}","nodeId":"n1","incarnation":"{{id}}"}""";
        foreach (var (path, body) in new[]
        {
            ("placement/host", enrollment),
            ("placement", policy),
            ("placement/resume", revisions),
            ("replica-assignments", move),
            ("expansions", expansion),
            ("removals", removal),
        })
        {
            var result = await SendAsync(uri, path, body, "admin-secret", HttpStatusCode.Conflict, token);
            _ = await Assert.That(result.GetProperty("code").GetString()).IsEqualTo("clusterMismatch");
        }

        var numeric = revisions.Replace("\"1\"", "1", StringComparison.Ordinal);
        _ = await SendAsync(uri, Pause, numeric, "admin-secret", HttpStatusCode.BadRequest, token);
        _ = await SendAsync(uri, "placement/resume", revisions, "pause-only", HttpStatusCode.Forbidden, token);
    }

    private async Task VerifyDenialsAsync(Uri uri, string body, CancellationToken token)
    {
        _ = await SendAsync(uri, Pause, body, null, HttpStatusCode.Unauthorized, token);
        _ = await SendAsync(uri, Pause, body, "expired", HttpStatusCode.Unauthorized, token);
        foreach (var bearer in new[] { "reader", "monitor", "unavailable" })
            _ = await SendAsync(uri, Pause, body, bearer, HttpStatusCode.Forbidden, token);

        var wrong = body.Replace(Id(501).ToString("D"), Id(502).ToString("D"), StringComparison.Ordinal);
        var mismatch = await SendAsync(uri, Pause, wrong, "admin-secret", HttpStatusCode.Conflict, token);
        _ = await Assert.That(mismatch.GetProperty("code").GetString()).IsEqualTo("clusterMismatch");
        foreach (var bad in new[] { "null", "{}", "secret", body.Insert(1, "\"secret\":1,"), body.Insert(1, "\"clusterId\":\"" + Id(501).ToString("D") + "\",") })
            _ = await SendAsync(uri, Pause, bad, "admin-secret", HttpStatusCode.BadRequest, token);

        _ = await SendAsync(uri, Pause + "?secret", body, "admin-secret", HttpStatusCode.BadRequest, token);
        _ = await SendAsync(uri, Pause, body.PadRight(16385), "admin-secret", HttpStatusCode.RequestEntityTooLarge, token);
        var pending = new Task<JsonElement>[4];
        for (var i = 0; i < pending.Length; i++)
            pending[i] = SendAsync(uri, Pause, body, "wait", HttpStatusCode.Forbidden, token);

        try
        {
            await _admitted.Task.WaitAsync(TimeSpan.FromSeconds(7), TimeProvider.System, token);
            _ = await SendAsync(uri, Pause, body, "admin-secret", HttpStatusCode.TooManyRequests, token);
        }
        finally
        {
            _ = _release.TrySetResult();
            _ = await Task.WhenAll(pending);
        }
    }

    private async ValueTask<ClusterCommandGrant> AuthorizeAsync(Guid clusterId, ClusterCommandKind command, string bearer, CancellationToken token)
    {
        if (clusterId != Id(501) || command == ClusterCommandKind.None)
            return ClusterCommandGrant.Forbidden;
        if (string.Equals(bearer, "wait", StringComparison.Ordinal))
        {
            if (Interlocked.Increment(ref _waiting) == 4)
                _ = _admitted.TrySetResult();

            await _release.Task.WaitAsync(token);
        }

        return bearer switch
        {
            "pause-only" when command == ClusterCommandKind.PauseRebalancing => ClusterCommandGrant.Administer(Id(702)),
            "admin-secret" => ClusterCommandGrant.Administer(Id(701)),
            "expired" => ClusterCommandGrant.Unauthenticated,
            "unavailable" => throw new InvalidOperationException("secret"),
            _ => ClusterCommandGrant.Forbidden,
        };
    }

    private async Task<JsonElement> SendAsync(Uri uri, string path, string body, string? bearer, HttpStatusCode expected, CancellationToken token)
    {
        var method = path.Equals("placement/host", StringComparison.Ordinal) || path.Equals("placement", StringComparison.Ordinal) ? HttpMethod.Put : HttpMethod.Post;
        using var request = new HttpRequestMessage(method, new Uri(uri, "/cluster/v1/" + path))
        {
            Content = new StringContent(body, Encoding.UTF8, "application/json"),
        };
        if (bearer != null)
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", bearer);

        using var response = await HttpClient.SendAsync(request, token);
        _ = await Assert.That(response.StatusCode).IsEqualTo(expected);
        if (expected == HttpStatusCode.NotFound)
            return default;

        _ = await Assert.That(response.Headers.CacheControl!.NoStore).IsTrue();
        using var document = JsonDocument.Parse(await response.Content.ReadAsStringAsync(token));
        var result = document.RootElement.Clone();
        if (expected == HttpStatusCode.Accepted)
            _ = await Assert.That(response.Headers.Location?.OriginalString).IsEqualTo("/cluster/v1/operations/" + result.GetProperty("operationRef").GetString());

        return result;
    }
}
