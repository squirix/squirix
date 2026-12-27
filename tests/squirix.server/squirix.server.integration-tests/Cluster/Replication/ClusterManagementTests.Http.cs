using System;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Server.IntegrationTests.Support.CatalogTestHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class ClusterManagementTests
{
    private readonly TaskCompletionSource _admitted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _resume = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _waiting;

    private ValueTask<ClusterReadAccess> AuthorizeAsync(Guid clusterId, string bearerToken, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (string.Equals(bearerToken, "wait", StringComparison.Ordinal))
            return WaitForAdmissionAsync(token);

        var grant = bearerToken switch
        {
            "reader" => ClusterReadAccess.Read,
            "operator" => ClusterReadAccess.ReadWithAddresses,
            "expired" => ClusterReadAccess.Unauthenticated,
            "unavailable" => throw new InvalidOperationException("private authorization failure"),
            _ => ClusterReadAccess.Forbidden,
        };
        return ValueTask.FromResult(clusterId == Id(501) ? grant : ClusterReadAccess.Forbidden);
    }

    private async Task<JsonElement> GetAsync(Uri origin, string path, string? bearer, HttpStatusCode expected, CancellationToken token)
    {
        using var request = new HttpRequestMessage(HttpMethod.Get, new Uri(origin, "/cluster/v1/" + path));
        if (bearer != null)
            request.Headers.Authorization = new AuthenticationHeaderValue("Bearer", bearer);

        using var response = await HttpClient.SendAsync(request, token);
        _ = await Assert.That(response.StatusCode).IsEqualTo(expected);
        var body = await response.Content.ReadAsStringAsync(token);
        if (body.Length == 0)
            return default;

        _ = await Assert.That(response.Headers.CacheControl!.NoStore).IsTrue();
        using var document = JsonDocument.Parse(body);
        return document.RootElement.Clone();
    }

    private async Task VerifyHttpAsync(SquirixServer enabled, SquirixServer disabled, CancellationToken token)
    {
        var uri = enabled.ManagementUri;
        _ = await GetAsync(disabled.ManagementUri, "topology", "reader", HttpStatusCode.NotFound, token);
        var anonymous = await GetAsync(uri, "snapshot", null, HttpStatusCode.Unauthorized, token);
        _ = await Assert.That(anonymous.TryGetProperty("clusterId", out _)).IsFalse();
        _ = await GetAsync(uri, "snapshot", "expired", HttpStatusCode.Unauthorized, token);
        _ = await GetAsync(uri, "snapshot", "monitor", HttpStatusCode.Forbidden, token);
        var denied = await GetAsync(uri, "node?nodeId=n1", "unavailable", HttpStatusCode.Forbidden, token);
        _ = await Assert.That(denied.GetRawText().Contains("private", StringComparison.Ordinal)).IsFalse();
        _ = await GetAsync(uri, "nodes?limit=1&limit=2", "reader", HttpStatusCode.BadRequest, token);
        var wrong = await GetAsync(uri, $"nodes?clusterId={Id(502):D}", "reader", HttpStatusCode.Conflict, token);
        _ = await Assert.That(wrong.GetProperty("error").GetProperty("code").GetString()).IsEqualTo("clusterMismatch");
        var node = await GetAsync(uri, "node?nodeId=%6E1", "reader", HttpStatusCode.OK, token);
        _ = await Assert.That(node.TryGetProperty("addresses", out _)).IsFalse();
        var privileged = await GetAsync(uri, "node?nodeId=n1", "operator", HttpStatusCode.OK, token);
        _ = await Assert.That(privileged.GetProperty("addresses").GetProperty("peer").GetString()).IsNotNull();
        var embedded = RequireTopology(await enabled.Cluster.GetTopologyAsync(cancellationToken: token));
        await VerifyHttpMapAsync(uri, embedded, token);
        await VerifyConsistencyAsync(enabled, token);
        await VerifyLimitAsync(uri, token);
    }

    private async Task VerifyConsistencyAsync(SquirixServer enabled, CancellationToken token)
    {
        var query = new ClusterTopologyQuery { RequireCatalogQuorum = true };
        var embedded = await enabled.Cluster.GetTopologyAsync(query, token);
        var expected = embedded.IsSuccess ? HttpStatusCode.OK : HttpStatusCode.Conflict;
        var response = await GetAsync(enabled.ManagementUri, "topology?consistency=confirmed", "reader", expected, token);
        if (embedded.IsSuccess)
        {
            _ = await Assert.That(response.GetProperty("consistency").GetString()).IsEqualTo("confirmed");
            _ = await Assert.That(response.GetProperty("data").GetProperty("isCatalogConfirmed").GetBoolean()).IsTrue();
        }
        else
        {
            _ = await Assert.That(embedded.Status).IsEqualTo(ClusterReadStatus.NotCatalogLeader);
            _ = await Assert.That(response.GetProperty("error").GetProperty("code").GetString()).IsEqualTo("notCatalogLeader");
        }

        var stale = await GetAsync(enabled.ManagementUri, "ranges?expectedCatalogRevision=0", "reader", HttpStatusCode.Conflict, token);
        _ = await Assert.That(stale.GetProperty("error").GetProperty("code").GetString()).IsEqualTo("revisionChanged");
    }

    private async Task VerifyLimitAsync(Uri uri, CancellationToken token)
    {
        var requests = new Task<JsonElement>[8];
        for (var i = 0; i < requests.Length; i++)
            requests[i] = GetAsync(uri, "nodes", "wait", HttpStatusCode.OK, token);

        try
        {
            await _admitted.Task.WaitAsync(TimeSpan.FromSeconds(7), TimeProvider.System, token);
            _ = await GetAsync(uri, "nodes", "reader", HttpStatusCode.TooManyRequests, token);
        }
        finally
        {
            _ = _resume.TrySetResult();
            _ = await Task.WhenAll(requests);
        }

        _ = await GetAsync(uri, "nodes", "reader", HttpStatusCode.OK, token);
    }

    private async ValueTask<ClusterReadAccess> WaitForAdmissionAsync(CancellationToken token)
    {
        if (Interlocked.Increment(ref _waiting) == 8)
            _ = _admitted.TrySetResult();

        await _resume.Task.WaitAsync(token);
        return ClusterReadAccess.Read;
    }

    private async Task VerifyHttpMapAsync(Uri uri, ClusterTopology embedded, CancellationToken token)
    {
        var snapshot = await GetAsync(uri, "snapshot", "reader", HttpStatusCode.OK, token);
        var topology = snapshot.GetProperty("data").GetProperty("topology");
        _ = await Assert.That(topology.GetProperty("clusterId").GetGuid()).IsEqualTo(embedded.ClusterId);
        _ = await Assert.That(topology.GetProperty("catalogRevision").GetString()).IsEqualTo(embedded.CatalogRevision?.ToString(CultureInfo.InvariantCulture));
        _ = await Assert.That(topology.GetProperty("metadataGroup").GetProperty("groupId").ValueKind).IsEqualTo(JsonValueKind.Null);
        var first = await GetAsync(uri, "ranges?limit=1", "reader", HttpStatusCode.OK, token);
        var cursor = first.GetProperty("continuation").GetString();
        _ = await GetAsync(uri, $"ranges?continuation={cursor}", "expired", HttpStatusCode.Unauthorized, token);
        _ = await GetAsync(uri, $"nodes?continuation={cursor}", "reader", HttpStatusCode.BadRequest, token);
        var next = await GetAsync(uri, $"ranges?continuation={cursor}", "reader", HttpStatusCode.OK, token);
        var final = next.GetProperty("data")[1];
        _ = await Assert.That(final.GetProperty("ownerGroupId").GetGuid()).IsEqualTo(embedded.Ranges[^1].OwnerGroupId);
        _ = await Assert.That(final.GetProperty("endExclusive").GetString()).IsEqualTo("18446744073709551616");
        _ = await GetAsync(uri, "groups/metadata", "reader", HttpStatusCode.OK, token);
        _ = await GetAsync(uri, "placement/host?nodeId=n1", "reader", HttpStatusCode.OK, token);
        _ = await GetAsync(uri, "placement", "reader", HttpStatusCode.OK, token);
        _ = await GetAsync(uri, "capabilities", "reader", HttpStatusCode.OK, token);
    }
}
