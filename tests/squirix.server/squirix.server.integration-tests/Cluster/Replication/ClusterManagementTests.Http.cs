using System;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Net.Http.Headers;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.Node.Services;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using static Squirix.Testing.ServerHosting.Support.CatalogTestHost;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

public sealed partial class ClusterManagementTests
{
    private readonly TaskCompletionSource _admitted = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource _resume = new(TaskCreationOptions.RunContinuationsAsynchronously);
    private int _waiting;

    private ValueTask<ReadAccess> AuthorizeAsync(Guid clusterId, string bearerToken, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        if (string.Equals(bearerToken, "wait", StringComparison.Ordinal))
            return WaitForAdmissionAsync(token);

        var grant = bearerToken switch
        {
            "reader" => ReadAccess.Read,
            "operator" => ReadAccess.ReadWithAddresses,
            "expired" => ReadAccess.Unauthenticated,
            "unavailable" => throw new InvalidOperationException("private authorization failure"),
            _ => ReadAccess.Forbidden,
        };
        return ValueTask.FromResult(clusterId == Id(501) ? grant : ReadAccess.Forbidden);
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

    private async Task VerifyDiscoveryAsync(Uri uri, CancellationToken token)
    {
        var discovery = await GetAsync(uri, "capabilities", "reader", HttpStatusCode.OK, token);
        _ = await Assert.That(discovery.GetProperty("consistency").GetString()).IsEqualTo("uninitialized");
        _ = await Assert.That(discovery.GetProperty("data").GetProperty("supportsTopology").GetBoolean()).IsTrue();
        _ = await GetAsync(uri, $"capabilities?clusterId={Id(502):D}", "reader", HttpStatusCode.Conflict, token);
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
        var embedded = ClusterReadChecks.RequireTopology(await enabled.Cluster.GetTopologyAsync(cancellationToken: token));
        await VerifyHttpMapAsync(uri, embedded, token);
        await VerifyConsistencyAsync(enabled, token);
        await VerifyOperationsAsync(enabled, token);
        await VerifyLimitAsync(uri, token);
    }

    private async Task VerifyOperationsAsync(SquirixServer enabled, CancellationToken token)
    {
        const string path = "operations?kind=groupDeclaration";
        var uri = enabled.ManagementUri;
        var cluster = enabled.Cluster;
        var page = await cluster.GetOperationsAsync(new PageQuery { OperationKind = OperationKind.GroupDeclaration, Limit = 1 }, token);
        if (!page.IsSuccess)
            throw new InvalidOperationException($"History read failed with {page.Status}.");

        var first = page.Operations[0];
        var detail = await cluster.GetOperationAsync(new OperationQuery { OperationRef = first.OperationRef }, token);
        _ = await Assert.That(detail.Operation?.GroupId).IsEqualTo(first.GroupId);
        var list = await GetAsync(uri, path + "&limit=1", "reader", HttpStatusCode.OK, token);
        _ = await Assert.That(list.GetProperty("data")[0].GetProperty("operationRef").GetString()).IsEqualTo(first.OperationRef);
        var cursor = list.GetProperty("continuation").GetString();
        _ = await GetAsync(uri, $"operations?continuation={cursor}", "reader", HttpStatusCode.BadRequest, token);
        _ = await GetAsync(uri, $"{path}&continuation={cursor}", "expired", HttpStatusCode.Unauthorized, token);
        var next = await GetAsync(uri, $"{path}&continuation={cursor}", "reader", HttpStatusCode.OK, token);
        _ = await Assert.That(next.GetProperty("data").GetArrayLength()).IsEqualTo(2);
        var single = await GetAsync(uri, $"operations/{first.OperationRef}", "reader", HttpStatusCode.OK, token);
        _ = await Assert.That(single.GetProperty("data").GetProperty("operationId").GetGuid()).IsEqualTo(first.OperationId);
        var matches = await GetAsync(uri, $"{path}&operationId={first.OperationId:D}", "reader", HttpStatusCode.OK, token);
        _ = await Assert.That(matches.GetProperty("data").GetArrayLength()).IsEqualTo(1);
        await VerifyUnknownAsync(enabled, first, token);
    }

    private async Task VerifyUnknownAsync(SquirixServer enabled, Operation first, CancellationToken token)
    {
        var uri = enabled.ManagementUri;
        var reference = new OperationKey(first.ClusterId, OperationKind.NodeRemoval, Id(999), 1).Encode();
        var unknown = await enabled.Cluster.GetOperationAsync(new OperationQuery { OperationRef = reference }, token);
        _ = await Assert.That(unknown.Status).IsEqualTo(ReadStatus.OperationUnknown);
        _ = await Assert.That(unknown.Operation).IsNull();
        _ = await Assert.That(unknown.IsConfirmed).IsFalse();
        var missing = await GetAsync(uri, $"operations/{reference}", "reader", HttpStatusCode.NotFound, token);
        _ = await Assert.That(missing.GetProperty("error").GetProperty("code").GetString()).IsEqualTo("resourceUnknown");
        _ = await GetAsync(uri, "operations/invalid", "reader", HttpStatusCode.BadRequest, token);
        _ = await GetAsync(uri, $"operations?operationId={first.OperationId:D}", "reader", HttpStatusCode.BadRequest, token);
        var other = new OperationKey(Id(502), first.Kind, first.OperationId, first.AcceptedRevision).Encode();
        _ = await GetAsync(uri, $"operations/{other}", "reader", HttpStatusCode.Conflict, token);
        var stale = new OperationQuery { OperationRef = first.OperationRef, ExpectedCatalogRevision = 0 };
        _ = await Assert.That((await enabled.Cluster.GetOperationAsync(stale, token)).Status).IsEqualTo(ReadStatus.RevisionChanged);
    }

    private async Task VerifyConsistencyAsync(SquirixServer enabled, CancellationToken token)
    {
        var local = await GetAsync(enabled.ManagementUri, "topology", "reader", HttpStatusCode.OK, token);
        _ = await Assert.That(local.GetProperty("consistency").GetString()).IsEqualTo("local");
        _ = await Assert.That(local.GetProperty("data").TryGetProperty("isCatalogConfirmed", out _)).IsFalse();
        var embedded = await enabled.Cluster.GetConfirmedTopologyAsync(cancellationToken: token);
        var expected = embedded.IsSuccess ? HttpStatusCode.OK : HttpStatusCode.Conflict;
        var response = await GetAsync(enabled.ManagementUri, "topology?consistency=confirmed", "reader", expected, token);
        if (embedded.IsSuccess)
        {
            _ = await Assert.That(response.GetProperty("consistency").GetString()).IsEqualTo("confirmed");
            _ = await Assert.That(response.GetProperty("data").TryGetProperty("isCatalogConfirmed", out _)).IsFalse();
        }
        else
        {
            _ = await Assert.That(embedded.Status).IsEqualTo(ReadStatus.NotCatalogLeader);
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

    private async ValueTask<ReadAccess> WaitForAdmissionAsync(CancellationToken token)
    {
        if (Interlocked.Increment(ref _waiting) == 8)
            _ = _admitted.TrySetResult();

        await _resume.Task.WaitAsync(token);
        return ReadAccess.Read;
    }

    private async Task VerifyHttpMapAsync(Uri uri, Topology embedded, CancellationToken token)
    {
        var snapshot = await GetAsync(uri, "snapshot", "reader", HttpStatusCode.OK, token);
        _ = await Assert.That(snapshot.GetProperty("eventCursor").GetString()).IsNotNullOrEmpty();
        _ = await Assert.That(snapshot.GetProperty("consistency").GetString()).IsEqualTo("local");
        var topology = snapshot.GetProperty("data").GetProperty("topology");
        _ = await Assert.That(topology.TryGetProperty("isCatalogConfirmed", out _)).IsFalse();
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
        var discovery = await GetAsync(uri, "capabilities", "reader", HttpStatusCode.OK, token);
        _ = await Assert.That(discovery.TryGetProperty("capabilities", out _)).IsFalse();
        _ = await Assert.That(discovery.GetProperty("data").GetProperty("supportsTopology").GetBoolean()).IsTrue();
    }
}
