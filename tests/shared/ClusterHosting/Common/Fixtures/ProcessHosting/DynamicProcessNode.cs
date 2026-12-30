using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using TUnit.Core;

namespace Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;

/// <summary>Reserves the three independent listeners and starts one dynamic cluster member as a child process.</summary>
internal sealed class DynamicProcessNode : IDisposable
{
    internal const string ClockLibraryPath = "/usr/lib/x86_64-linux-gnu/faketime/libfaketime.so.1";
    private readonly string? _clockAdjustmentPath;
    private readonly Guid _incarnation = Guid.NewGuid();
    private readonly bool _isolatedUser;

    private readonly ProcessPortReservation _native = ProcessPortReservation.Reserve();
    private readonly bool _observeHandoff;
    private readonly ProcessPortReservation _peer = ProcessPortReservation.Reserve();
    private readonly ProcessPortReservation _resp = ProcessPortReservation.Reserve();

    internal DynamicProcessNode(string nodeId, string? clockAdjustmentPath = null, bool isolatedUser = false, bool observeHandoff = false)
    {
        NodeId = nodeId;
        PeerUri = _peer.Uri;
        DynamicProcessTls.RegisterNativePort(_native.Uri.Port);
        _clockAdjustmentPath = clockAdjustmentPath;
        _isolatedUser = isolatedUser;
        _observeHandoff = observeHandoff;
    }

    internal bool AcceptExpansion { get; init; }

    internal TestJwtCredentials? Management { get; init; }

    internal string NodeId { get; }

    internal bool ObserveRegister { get; init; }

    internal bool ObserveResp { get; init; }

    internal int PeerPort => _peer.Uri.Port;

    internal Uri PeerUri { get; set; }

    internal int? RangeSamplingSeconds { get; init; }

    internal Uri RespUri => new UriBuilder(_resp.Uri) { Scheme = "rediss" }.Uri;

    internal (string Mode, string Ready)? Sweep { get; init; }

    internal Uri Uri => _native.Uri;

    public void Dispose()
    {
        DynamicProcessTls.ReleaseNativePort(_native.Uri.Port);
        _native.Dispose();
        _peer.Dispose();
        _resp.Dispose();
    }

    internal static async Task<ServerProcess[]> AwaitClusterStartupAsync(Guid clusterId, DynamicProcessNode[] nodes, Task<ServerProcess>[] starting)
    {
        try
        {
            return await Task.WhenAll(starting);
        }
        catch (Exception)
        {
            // Await surfaces just one failure. The first voter to time out may be waiting for another node that failed to start.
            for (var i = 0; i < starting.Length; i++)
            {
                var task = starting[i];
                TestContext.GetRequiredCurrent().Output.WriteLine($"Genesis {clusterId:D} node {nodes[i].NodeId} native {nodes[i].Uri} peer {nodes[i].PeerUri} RESP {nodes[i].RespUri} startup {task.Status}");
                if (task.Exception is not { } failure)
                    continue;
                foreach (var error in failure.InnerExceptions)
                    TestContext.GetRequiredCurrent().Output.WriteLine(error.Message);
            }

            throw;
        }
    }

    /// <summary>After all starts settle, signal every live child before waiting for cleanup of the cluster.</summary>
    /// <param name="starts">Completed startup tasks, including failures already handled by the launcher.</param>
    internal static async Task DisposeStartedAsync(Task<ServerProcess>[] starts)
    {
        var stops = new Task[starts.Length];
        for (var i = 0; i < starts.Length; i++)
        {
            var start = starts[i];
            stops[i] = start.IsCompletedSuccessfully ? (await start).DisposeAsync().AsTask() : Task.CompletedTask;
        }

        await Task.WhenAll(stops);
    }

    internal JsonObject Describe() => new()
    {
        [nameof(NodeId)] = NodeId,
        ["Incarnation"] = _incarnation,
        ["NativeAddress"] = _native.Uri.AbsoluteUri,
        ["PeerAddress"] = PeerUri.AbsoluteUri,
        ["RespAddress"] = RespUri.AbsoluteUri,
    };

    internal Task<ServerProcess> JoinAsync(string directory, Guid clusterId, DynamicProcessNode seed, int replicaCount, CancellationToken token) =>
        JoinAsync(directory, clusterId, (seed.NodeId, seed.PeerUri), replicaCount, token);

    internal Task<ServerProcess> JoinAsync(string directory, Guid clusterId, (string NodeId, Uri Address) seed, int replicaCount, CancellationToken token) => StartAsync(
        directory,
        clusterId,
        null,
        replicaCount,
        token,
        new JsonObject
        {
            ["Seeds"] = new JsonArray(new JsonObject { [nameof(NodeId)] = seed.NodeId, [nameof(Uri)] = seed.Address.AbsoluteUri }),
            ["PeerAddress"] = PeerUri.AbsoluteUri,
            ["NativeAddress"] = _native.Uri.AbsoluteUri,
            ["RespAddress"] = RespUri.AbsoluteUri,
        });

    internal Task<ServerProcess> StartAsync(
        string directory,
        Guid clusterId,
        string? manifest,
        int replicaCount,
        CancellationToken token,
        JsonObject? join = null,
        JsonObject? metadataReplacement = null) => LaunchAsync(directory, clusterId, manifest, replicaCount, (true, join, metadataReplacement), token);

    internal Task<ServerProcess> StartBeforeReadyAsync(string directory, Guid clusterId, string? manifest, int replicaCount, CancellationToken token) =>
        LaunchAsync(directory, clusterId, manifest, replicaCount, (false, null, null), token);

    private void ConfigureManagement(ProcessStartInfo start)
    {
        if (Management is { } credentials)
        {
            start.Environment["SQUIRIX_CLUSTER_MANAGEMENT"] = "true";
            start.Environment["SQUIRIX_JWT_SIGNING_KEY"] = credentials.Base64SigningKey;
            start.Environment["SQUIRIX_JWT_ISSUER"] = credentials.Issuer;
            start.Environment["SQUIRIX_JWT_AUDIENCE"] = credentials.Audience;
        }
    }

    private void ConfigureHandoffLogging(ProcessStartInfo start)
    {
        start.Environment["Logging__Console__FormatterName"] = "simple";
        start.Environment["Logging__Console__LogLevel__Squirix.Server.ClusterRuntime.Handoff"] = "Debug";
        if (ObserveResp)
        {
            start.Environment["Logging__Console__LogLevel__Squirix.Server.Adapters.Endpoint.NativeTlsListener"] = "Debug";
            start.Environment["Logging__Console__LogLevel__Squirix.Server.Node.Services.CatalogRespRangeAuthority"] = "Debug";
        }

        if (ObserveRegister)
        {
            start.Environment["Logging__Console__LogLevel__Squirix.Server.Node.Services.ReplicaGroupCommitter"] = "Debug";
            start.Environment["Logging__Console__LogLevel__Squirix.Server.Node.Services.ReplicaElectionService"] = "Information";
        }
    }

    private Task<ServerProcess> LaunchAsync(
        string directory,
        Guid clusterId,
        string? manifest,
        int replicaCount,
        (bool WaitForReady, JsonObject? Join, JsonObject? MetadataReplacement) startup,
        CancellationToken token)
    {
        var path = Path.Join(directory, NodeId + ".pfx");
        return ServerProcess.StartAsync(
            false,
            token,
            async (start, stopping) =>
            {
                ConfigureManagement(start);
                if (RangeSamplingSeconds is { } seconds)
                    start.Environment["SQUIRIX_TEST_RANGE_SAMPLING_SECONDS"] = seconds.ToString(CultureInfo.InvariantCulture);

                start.Environment["SQUIRIX_CLUSTER_MTLS_INTERNAL_PORT"] = _peer.Uri.Port.ToString(CultureInfo.InvariantCulture);
                start.Environment["SQUIRIX_CLUSTER_MTLS_CERT_PFX_PATH"] = path;
                start.Environment["SQUIRIX_CLUSTER_MTLS_CA_PATH"] = Path.Join(directory, "ca.pem");
                var localCertificate = Path.Join(start.WorkingDirectory, "localhost.pfx");
                await DynamicProcessTls.WriteCertificateAsync(localCertificate, stopping);
                start.Environment["SQUIRIX_TLS_CERTIFICATE_PATH"] = localCertificate;
                _ = start.Environment.Remove("SQUIRIX_TLS_CERTIFICATE_PASSWORD");

                if (_clockAdjustmentPath != null)
                {
                    start.Environment["LD_PRELOAD"] = ClockLibraryPath;
                    start.Environment["FAKETIME_TIMESTAMP_FILE"] = _clockAdjustmentPath;
                    start.Environment["FAKETIME_NO_CACHE"] = "1";
                    start.Environment["FAKETIME_DONT_FAKE_MONOTONIC"] = "1";
                    start.Environment["FAKETIME_FORCE_MONOTONIC_FIX"] = "0";
                }

                start.ArgumentList.Add("--metrics");
                if (Sweep is { } sweep)
                {
                    start.Environment["SQUIRIX_SWEEP_MODE"] = sweep.Mode;
                    start.Environment["SQUIRIX_SWEEP_READY"] = sweep.Ready;
                }

                if (AcceptExpansion && manifest != null)
                {
                    start.ArgumentList.Add("--expansion-request");
                    start.ArgumentList.Add(Path.Join(directory, "expansion.json"));
                }

                if (_observeHandoff)
                    ConfigureHandoffLogging(start);

                start.Environment["SQUIRIX_RESP_ENABLED"] = "true";
                start.Environment["SQUIRIX_RESP_PORT"] = _resp.Uri.Port.ToString(CultureInfo.InvariantCulture);
                var settings = Settings(directory, clusterId, manifest, replicaCount, startup.Join, startup.MetadataReplacement);
                await File.WriteAllTextAsync(Path.Join(start.WorkingDirectory, "appsettings.json"), settings.ToJsonString(), stopping);
                if (_isolatedUser)
                    await LinuxPeerPartition.UseTestUserAsync(start, directory, NodeId, stopping);

                _peer.ReleaseForStart();
                _resp.ReleaseForStart();
            },
            _native,
            DynamicProcessTls.CreateClientOptions(),
            startup.WaitForReady);
    }

    private JsonObject Settings(string directory, Guid clusterId, string? manifest, int replicaCount, JsonObject? join, JsonObject? metadataReplacement)
    {
        var options = new JsonObject
        {
            ["ClusterId"] = clusterId.ToString("D"),
            [nameof(NodeId)] = NodeId,
            [nameof(Uri)] = _native.Uri.AbsoluteUri,
            ["ReplicaCount"] = replicaCount,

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
