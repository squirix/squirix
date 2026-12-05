using System;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.E2ETests.Fixtures.ProcessHosting;

/// <summary>Reserves the three independent listeners and starts one dynamic cluster member as a child process.</summary>
internal sealed class DynamicProcessNode : IDisposable
{
    private readonly ProcessPortReservation _native = ProcessPortReservation.Reserve();
    private readonly ProcessPortReservation _peer = ProcessPortReservation.Reserve();
    private readonly ProcessPortReservation _resp = ProcessPortReservation.Reserve();
    private readonly Guid _incarnation = Guid.NewGuid();

    internal DynamicProcessNode(string nodeId)
    {
        NodeId = nodeId;
    }

    internal Uri Uri => _native.Uri;
    internal Uri RespUri => new UriBuilder(_resp.Uri) { Scheme = "rediss" }.Uri;
    internal string NodeId { get; }

    public void Dispose()
    {
        _native.Dispose();
        _peer.Dispose();
        _resp.Dispose();
    }

    internal JsonObject Describe() => new()
    {
        [nameof(NodeId)] = NodeId,
        ["Incarnation"] = _incarnation,
        ["NativeAddress"] = _native.Uri.AbsoluteUri,
        ["PeerAddress"] = _peer.Uri.AbsoluteUri,
        ["RespAddress"] = RespUri.AbsoluteUri,
    };

    internal Task<ServerProcess> JoinAsync(string directory, Guid clusterId, DynamicProcessNode seed, int replicaCount, CancellationToken token) =>
        StartAsync(directory, clusterId, null, replicaCount, token, new JsonObject
        {
            ["Seeds"] = new JsonArray(new JsonObject { [nameof(NodeId)] = seed.NodeId, [nameof(Uri)] = seed._peer.Uri.AbsoluteUri }),
            ["PeerAddress"] = _peer.Uri.AbsoluteUri,
            ["NativeAddress"] = _native.Uri.AbsoluteUri,
            ["RespAddress"] = RespUri.AbsoluteUri,
        });

    internal Task<ServerProcess> StartAsync(
        string directory, Guid clusterId, string? manifest, int replicaCount, CancellationToken token, JsonObject? join = null, JsonObject? metadataReplacement = null)
    {
        var path = Path.Join(directory, NodeId + ".pfx");
        return ServerProcess.StartAsync(
            false,
            token,
            async (start, stopping) =>
            {
                start.Environment["SQUIRIX_CLUSTER_MTLS_INTERNAL_PORT"] = _peer.Uri.Port.ToString(CultureInfo.InvariantCulture);
                start.Environment["SQUIRIX_CLUSTER_MTLS_CERT_PFX_PATH"] = path;
                start.Environment["SQUIRIX_CLUSTER_MTLS_CA_PATH"] = Path.Join(directory, "ca.pem");
                if (Environment.GetEnvironmentVariable("SQUIRIX_TEST_LOCALHOST_TLS_PFX") is { } localCertificate)
                {
                    start.Environment["SQUIRIX_TLS_CERTIFICATE_PATH"] = localCertificate;
                    start.Environment["SQUIRIX_TLS_CERTIFICATE_PASSWORD"] = "dynamic-process-test";
                }

                start.ArgumentList.Add("--metrics");
                start.Environment["SQUIRIX_RESP_ENABLED"] = "true";
                start.Environment["SQUIRIX_RESP_PORT"] = _resp.Uri.Port.ToString(CultureInfo.InvariantCulture);
                var settings = Settings(directory, clusterId, manifest, replicaCount, join, metadataReplacement);
                await File.WriteAllTextAsync(Path.Join(start.WorkingDirectory, "appsettings.json"), settings.ToJsonString(), stopping);
                _peer.ReleaseForStart();
                _resp.ReleaseForStart();
            },
            _native);
    }

    private JsonObject Settings(string directory, Guid clusterId, string? manifest, int replicaCount, JsonObject? join, JsonObject? metadataReplacement)
    {
        var options = new JsonObject
        {
            ["ClusterId"] = clusterId.ToString("D"),
            [nameof(NodeId)] = NodeId,
            [nameof(Uri)] = _native.Uri.AbsoluteUri,
            ["ReplicaCount"] = replicaCount,
            ["DynamicClusterEnabled"] = true,
            ["PersistenceEnabled"] = true,
            ["ReplicationEnabled"] = true,
            ["AutomaticFailoverEnabled"] = true,
            ["QuorumReadsEnabled"] = true,
            ["DataDirectory"] = Path.Join(directory, NodeId),
        };
        if (manifest != null)
            options["GenesisManifestPath"] = manifest;
        if (join != null)
            options["Join"] = join;
        if (metadataReplacement != null)
            options["MetadataReplacement"] = metadataReplacement.DeepClone();

        return new JsonObject
        {
            ["Squirix"] = new JsonObject
            {
                ["Cluster"] = options,
                ["PrometheusMetrics"] = new JsonObject { ["Enabled"] = true },
            },
        };
    }
}
