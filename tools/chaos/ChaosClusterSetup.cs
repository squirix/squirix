using System;
using System.Buffers.Text;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Creates the containers, client and storage used by one chaos run.</summary>
internal sealed class ChaosClusterSetup
{
    internal const string Volume = "/data/cluster";
    internal const int ManifestVersion = 2;

    private readonly ChaosSession session;

    internal ChaosClusterSetup(ChaosSession session)
    {
        this.session = session;
    }

    internal static JsonObject CreateGenesis(Guid clusterId, string[] nodes)
    {
        var voters = new JsonArray();
        var dataMembers = new JsonArray();
        var hosts = new JsonArray();
        for (var index = 0; index < nodes.Length; index++)
        {
            var address = nodes[index];
            var member = new JsonObject
            {
                ["NodeId"] = $"n{index}",
                ["Incarnation"] = Guid.NewGuid().ToString("D"),
                ["NativeAddress"] = $"https://{address}:5000/",
                ["PeerAddress"] = $"https://{address}:5001/",
                ["RespAddress"] = $"rediss://{address}:5003/",
            };
            var memberList = index < 3 ? voters : dataMembers;
            memberList.Insert(memberList.Count, member);
            hosts.Insert(hosts.Count, new JsonObject
            {
                ["NodeId"] = $"n{index}",
                ["Incarnation"] = member["Incarnation"]!.DeepClone(),
                ["Host"] = address,
                ["Domain"] = address,
                ["Eligible"] = true,
                ["ReplicaLimit"] = 64,
                ["LeaderLimit"] = 32,
                ["Capacity"] = Resources(8L << 30, 64L << 30, 8 * TimeSpan.TicksPerSecond, 1L << 30, 100000),
                ["Reserved"] = Resources(0, 0, 0, 0, 0),
                ["PerReplica"] = Resources(64L << 20, 512L << 20, 1000000, 8L << 20, 1000),
            });
        }

        var manifest = new JsonObject
        {
            ["Version"] = ManifestVersion,
            ["ClusterId"] = clusterId.ToString("D"),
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
        if (dataMembers.Count != 0)
            manifest["DataMembers"] = dataMembers;

        return manifest;

        static JsonObject Resources(long memory, long disk, long cpu, long network, long flush)
        {
            return new JsonObject
            {
                ["Memory"] = memory,
                ["Disk"] = disk,
                ["Cpu"] = cpu,
                ["Network"] = network,
                ["Flush"] = flush,
            };
        }
    }

    internal static JsonObject CreateSettings(Guid clusterId, string node, int index, int replicas) => new()
    {
        ["Squirix"] = new JsonObject
        {
            ["Cluster"] = new JsonObject
            {
                ["ClusterId"] = clusterId.ToString("D"),
                ["NodeId"] = $"n{index}",
                ["Uri"] = $"https://{node}:5000/",
                ["GenesisManifestPath"] = "genesis.json",
                ["ReplicaCount"] = replicas,
                ["PersistenceEnabled"] = true,
                ["ReplicationEnabled"] = true,
                ["AutomaticFailoverEnabled"] = true,
                ["QuorumReadsEnabled"] = true,

                // ext4 lost+found and the fault injector's fill file belong outside the range volume.
                ["DataDirectory"] = Volume,
            },
            ["PrometheusMetrics"] = new JsonObject { ["enabled"] = true },
        },
    };

    internal async Task StartAsync()
    {
        if (!this.session.LeaderExit)
        {
            var filesystem = (await this.session.CommandAsync(["stat", "-f", "-c", "%T", this.session.Options.Output]).ConfigureAwait(false)).Trim();
            var shared = filesystem switch
            {
                "9p" or "drvfs" or "cifs" or "smb2" or "virtiofs" => true,
                _ => false,
            };
            if (shared)
                throw new IOException($"Process chaos requires local Linux storage; output is on {filesystem}. Keep the run directory, clock files and disk images inside the Linux VM, then copy artifacts to the host after cleanup.");

            this.session.RootUser = string.Equals((await this.session.CommandAsync(["id", "-u"]).ConfigureAwait(false)).Trim(), "0", StringComparison.Ordinal);
        }

        var image = (await this.session.DockerAsync(["image", "inspect", "-f", "{{.Id}}", this.session.Options.Image]).ConfigureAwait(false)).Trim();
        await this.session.RecordAsync("starting", new JsonObject { ["image_id"] = image }).ConfigureAwait(false);
        await this.CreateCertificatesAsync().ConfigureAwait(false);
        _ = await this.session.DockerAsync(["network", "create", this.session.Name]).ConfigureAwait(false);
        this.session.NetworkCreated = true;
        var genesis = CreateGenesis(this.session.ClusterId, this.session.Nodes).ToJsonString();
        for (var index = 0; index < this.session.Nodes.Length; index++)
            await this.StartNodeAsync(index, genesis).ConfigureAwait(false);

        var addresses = new JsonArray();
        foreach (var node in this.session.Nodes)
        {
            var address = this.session.StableAddress ? $"{node}-address" : node;
            JsonNode? ip = (await this.session.DockerAsync(["inspect", "-f", "{{range .NetworkSettings.Networks}}{{.IPAddress}}{{end}}", address]).ConfigureAwait(false)).Trim();
            addresses.Add(ip);
        }

        await this.session.RecordAsync("nodes-started", new JsonObject { ["addresses"] = addresses }).ConfigureAwait(false);
        var probes = new ChaosClusterFaults(this.session);
        _ = await this.session.WaitAsync(
            async () =>
            {
                await this.session.RequireRunningNodesAsync("Node failed startup: ").ConfigureAwait(false);
                for (var i = 0; i < this.session.Nodes.Length; i++)
                {
                    if (await probes.ProbeAsync(i, "/health/ready", [200]).ConfigureAwait(false) == null)
                        return false;
                }

                return true;
            },
            90,
            "Range founders did not become ready").ConfigureAwait(false);
        await this.session.RecordAsync("founders-ready").ConfigureAwait(false);
        await this.StartClientAsync().ConfigureAwait(false);
    }

    private static string CreateToken(byte[] key)
    {
        var now = TimeProvider.System.GetUtcNow().ToUnixTimeSeconds();
        var claims = new JsonObject { ["iss"] = "squirix-chaos", ["aud"] = "squirix-chaos", ["nbf"] = now - 600, ["exp"] = now + 7200 };
        var payload = Base64Url.EncodeToString("""{"alg":"HS256","typ":"JWT"}"""u8) + "."
            + Base64Url.EncodeToString(Encoding.UTF8.GetBytes(claims.ToJsonString()));
        return payload + "." + Base64Url.EncodeToString(HMACSHA256.HashData(key, Encoding.ASCII.GetBytes(payload)));
    }

    private async Task CreateCertificatesAsync()
    {
        var certs = Directory.CreateDirectory(Path.Join(this.session.Options.Output, "certs")).FullName;
        var caKey = Path.Join(certs, "ca.key");
        var ca = Path.Join(certs, "ca.crt");
        _ = await this.session.CommandAsync(["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-keyout", caKey, "-out", ca, "-subj", "/CN=Chaos CA"]).ConfigureAwait(false);
        for (var index = 0; index < this.session.Nodes.Length; index++)
        {
            var prefix = Path.Join(certs, index.ToString(CultureInfo.InvariantCulture));
            var pemKey = prefix + ".key";
            var csr = prefix + ".csr";
            var crt = prefix + ".crt";
            var extensions = prefix + ".ext";
            _ = await this.session.CommandAsync(["openssl", "req", "-newkey", "rsa:2048", "-nodes", "-keyout", pemKey, "-out", csr, "-subj", $"/CN=n{index}"]).ConfigureAwait(false);
            await File.WriteAllTextAsync(extensions, $"subjectAltName=DNS:{this.session.Nodes[index]}\nextendedKeyUsage=serverAuth,clientAuth\n", this.session.Cancellation).ConfigureAwait(false);
            _ = await this.session.CommandAsync(["openssl", "x509", "-req", "-in", csr, "-CA", ca, "-CAkey", caKey, "-CAcreateserial", "-days", "2", "-extfile", extensions, "-out", crt]).ConfigureAwait(false);
            _ = await this.session.CommandAsync(["openssl", "pkcs12", "-export", "-inkey", pemKey, "-in", crt, "-certfile", ca, "-passout", "pass:", "-out", prefix + ".pfx"]).ConfigureAwait(false);
        }
    }

    private async Task StartNodeAsync(int index, string genesis)
    {
        var node = this.session.Nodes[index];
        var directory = Directory.CreateDirectory(this.session.NodeDirectory(index)).FullName;
        var data = await this.DataMountAsync(directory).ConfigureAwait(false);
        await File.WriteAllTextAsync(Path.Join(directory, "clock"), "+0", this.session.Cancellation).ConfigureAwait(false);
        await File.WriteAllTextAsync(Path.Join(directory, "genesis.json"), genesis, this.session.Cancellation).ConfigureAwait(false);
        var settings = CreateSettings(this.session.ClusterId, node, index, this.session.Options.Replicas);
        await File.WriteAllTextAsync(Path.Join(directory, "settings.json"), settings.ToJsonString(), this.session.Cancellation).ConfigureAwait(false);
        var environment = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["SQUIRIX_CLUSTER_MTLS_INTERNAL_PORT"] = "5001",
            ["SQUIRIX_CLUSTER_MTLS_CERT_PFX_PATH"] = $"/certs/{index}.pfx",
            ["SQUIRIX_CLUSTER_MTLS_CA_PATH"] = "/certs/ca.crt",
            ["SQUIRIX_TLS_CERTIFICATE_PATH"] = $"/certs/{index}.pfx",
            ["SQUIRIX_RESP_ENABLED"] = "true",
            ["SQUIRIX_RESP_BIND_ADDRESS"] = "0.0.0.0",
            ["SQUIRIX_RESP_PORT"] = "5003",
            ["SQUIRIX_MANAGEMENT_URI"] = "https://127.0.0.1:5002",
            ["DOTNET_PROCESSOR_COUNT"] = "2",
            ["Logging__LogLevel__Default"] = this.session.LeaderExit ? "Information" : "Warning",
            ["FAKETIME_TIMESTAMP_FILE"] = "/config/clock",
            ["FAKETIME_NO_CACHE"] = "1",
            ["FAKETIME_DONT_FAKE_MONOTONIC"] = "1",
            ["FAKETIME_FORCE_MONOTONIC_FIX"] = "0",
            ["SQUIRIX_JWT_ISSUER"] = "squirix-chaos",
            ["SQUIRIX_JWT_AUDIENCE"] = "squirix-chaos",
            ["SQUIRIX_JWT_SIGNING_KEY"] = Convert.ToBase64String(this.session.SigningKey),
        };
        if (!this.session.LeaderExit)
            environment["LD_PRELOAD"] = "/usr/lib/x86_64-linux-gnu/faketime/libfaketime.so.1";
        if (this.session.DiskRecovery)
            environment["Logging__Console__FormatterName"] = "json";
        else
            environment["SQUIRIX_EXPERIMENTAL_LEADERSHIP_TRANSFER"] = "1";

        var network = this.session.Name;
        if (this.session.StableAddress)
        {
            // The address remains routable when the server process exits.
            var anchor = $"{node}-address";
            this.session.Created.Add(anchor);
            _ = await this.session.DockerAsync(
                ["run", "-d", "--name", anchor, "--network", network, "--network-alias", node, "--entrypoint", "/bin/sleep", this.session.Options.Image, "infinity"]).ConfigureAwait(false);
            network = $"container:{anchor}";
        }

        var args = new List<string>
        {
            "run", "-d", "--name", node, "--network", network,
            "--mount", $"type=bind,src={Path.Join(this.session.Options.Output, "certs")},dst=/certs,readonly",
            "--mount", $"type=bind,src={directory},dst=/config,readonly",
            "--mount", data,
        };
        if (!this.session.LeaderExit)
            args.AddRange(["--cap-add", "NET_ADMIN"]);

        foreach (var (key, value) in environment)
            args.AddRange(["-e", $"{key}={value}"]);

        this.session.Created.Add(node);
        args.AddRange([
            this.session.Options.Image, "dotnet", "/app/server/Squirix.Server.Host.dll", "run",
            "--settings", "/config/settings.json", "--persist", "--enable-replication", "--metrics",
        ]);
        _ = await this.session.DockerAsync([.. args]).ConfigureAwait(false);
    }

    private async Task<string> DataMountAsync(string directory)
    {
        if (this.session.LeaderExit)
            return "type=volume,dst=/data";

        var data = Directory.CreateDirectory(Path.Join(directory, "data")).FullName;
        var disk = Path.Join(directory, "disk.img");
        using (var handle = File.OpenHandle(disk, FileMode.CreateNew, FileAccess.Write))
            RandomAccess.SetLength(handle, 256L * 1024 * 1024);

        _ = await this.session.CommandAsync(["mkfs.ext4", "-q", "-F", "-m", "0", disk]).ConfigureAwait(false);
        _ = await this.session.PrivilegedAsync(["mount", "-o", "loop", disk, data]).ConfigureAwait(false);
        this.session.Mounted.Add(data);
        return $"type=bind,src={data},dst=/data";
    }

    private async Task StartClientAsync()
    {
        var control = Directory.CreateDirectory(this.session.ControlDirectory).FullName;
        var test = this.session.DiskRecovery ? "DiskFullRecoversConfirmedWrites" : "ProcessFaultsKeepRegistersLinearizable";
        var endpoints = new string[this.session.Nodes.Length];
        for (var i = 0; i < endpoints.Length; i++)
            endpoints[i] = $"https://{this.session.Nodes[i]}:5000";

        this.session.Created.Add(this.session.Client);
        _ = await this.session.DockerAsync([
            "run", "-d", "--name", this.session.Client, "--network", this.session.Name,
            "--mount", $"type=bind,src={Path.Join(this.session.Options.Output, "certs")},dst=/certs,readonly",
            "--mount", $"type=bind,src={control},dst=/control",
            "-e", "DOTNET_PROCESSOR_COUNT=2", "-e", "SQUIRIX_CHAOS_CONTROL=/control",
            "-e", $"SQUIRIX_CHAOS_STEPS={this.session.Plan.Count}",
            "-e", $"SQUIRIX_CHAOS_PROBE_STEP={this.session.ClientProbeStep}",
            "-e", $"SQUIRIX_CHAOS_TOKEN={CreateToken(this.session.SigningKey)}",
            "-e", $"SQUIRIX_CHAOS_ENDPOINTS={string.Join(';', endpoints)}",
            this.session.Options.Image, "dotnet", "/app/client/Squirix.ChaosTests.dll",
            "--treenode-filter", $"/*/*/ProcessChaosTests/{test}", "--report-trx", "--results-directory", "/control/results",
        ]).ConfigureAwait(false);
    }
}
