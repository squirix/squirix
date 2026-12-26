using System;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.IntegrationTests.Support;
using Squirix.Server.Node.Replication;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Replication;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests;

/// <summary>Verifies the standalone server host doctor command reports replica diagnostics.</summary>
public sealed class DoctorCommandTests : NodeIntegrationTestBase
{
    private const string MismatchError = "[Squirix.Server] Error: Durable replica state in the data directory does not match the configured topology; " +
                                         "see the MISMATCH, UNREADABLE, or MISSING lines above.";

    private static readonly Guid Cluster = new(0x15a492b1, 0x65d2, 0x48ce, 0x91, 0xfd, 0x52, 0xaa, 0xf3, 0x76, 0x39, 0xa1);
    private static readonly string ClusterId = Cluster.ToString("D");

    /// <summary>Checks the effective port and durations loaded by the standalone host.</summary>
    /// <param name="flags">Explicit command-line overrides.</param>
    /// <param name="port">Expected RESP port.</param>
    /// <param name="interval">Expected expiration sweep interval.</param>
    /// <param name="wait">Expected group commit wait.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments("", 6381, 350, 8)]
    [Arguments("--resp-port 0 --expiration-sweep-interval-ms -1 --journal-group-commit-max-wait-ms 0", 0, -1, 0)]
    [Arguments("--expiration-sweep-interval-ms 1 --journal-group-commit-max-wait-ms 100", 6381, 1, 100)]
    public async Task DoctorReportsEffectiveRuntimeOptions(string flags, int port, int interval, int wait, CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-cli-settings");
        var path = Path.Join(dir, "settings.json");
        const string settings = """{"Squirix":{"Resp":{"Port":6381},"Cluster":{"ExpirationSweepIntervalMilliseconds":350,"Journal":{"GroupCommitMaxWait":"00:00:00.008"}}}}""";
        await File.WriteAllTextAsync(path, settings, cancellationToken);
        var (exit, output) = await Host.RunHostAsync($"exec \"{await Host.FindHostDllAsync()}\" doctor --settings \"{path}\" {flags}", cancellationToken);
        _ = await Assert.That(exit).IsEqualTo(0);
        _ = await Assert.That(output).Contains(string.Create(CultureInfo.InvariantCulture, $"RESP port: {port}{Environment.NewLine}"), StringComparison.Ordinal);
        _ = await Assert.That(output).Contains(
            string.Create(CultureInfo.InvariantCulture, $"Expiration sweep interval (ms): {interval}{Environment.NewLine}"),
            StringComparison.Ordinal);
        _ = await Assert.That(output).Contains(
            string.Create(CultureInfo.InvariantCulture, $"Journal group commit max wait (ms): {wait}{Environment.NewLine}"),
            StringComparison.Ordinal);
    }

    /// <summary>Checks argument syntax and delegates range errors to server configuration validation.</summary>
    /// <param name="flags">Invalid arguments.</param>
    /// <param name="error">Expected diagnostic.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments("--resp-port 65536", "RESP port must be between")]
    [Arguments("--expiration-sweep-interval-ms 0", "ExpirationSweepIntervalMilliseconds must be")]
    [Arguments("--journal-group-commit-max-wait-ms 101", "Journal GroupCommitMaxWait must be")]
    [Arguments("--journal-group-commit-max-wait-ms 0.5", "requires a 32-bit integer")]
    [Arguments("--resp-port", "requires a value")]
    public async Task DoctorRejectsInvalidRuntimeOptions(string flags, string error, CancellationToken cancellationToken)
    {
        var (exit, output) = await Host.RunHostAsync($"exec \"{await Host.FindHostDllAsync()}\" doctor {flags}", cancellationToken);
        _ = await Assert.That(exit).IsEqualTo(1);
        _ = await Assert.That(output).Contains(error, StringComparison.Ordinal);
    }

    /// <summary>Doctor checks memory eviction against the same file, environment and flag as run.</summary>
    /// <param name="fileEnabled">Whether accounting is enabled in the selected file.</param>
    /// <param name="environment">The environment override in the child process.</param>
    /// <param name="flag">Whether the operator explicitly enables accounting.</param>
    /// <param name="success">Whether the resulting combination may start.</param>
    /// <param name="cancellationToken">Test cancellation.</param>
    [Test]
    [Arguments(false, null, false, false)]
    [Arguments(true, null, false, true)]
    [Arguments(true, "false", false, false)]
    [Arguments(false, "true", false, true)]
    [Arguments(false, "false", true, true)]
    public async Task DoctorChecksMemoryEviction(bool fileEnabled, string? environment, bool flag, bool success, CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-memory");
        var path = Path.Join(dir, "custom.json");
        var section = fileEnabled ? ""","MemoryPressure":{"memoryAccountingEnabled":true}""" : string.Empty;
        await File.WriteAllTextAsync(path, """{"Cluster":{}""" + section + "}", cancellationToken);
        var hostDll = await Host.FindHostDllAsync();
        var arguments = $"exec \"{hostDll}\" doctor --settings \"{path}\" --cache-eviction memory";
        if (flag)
            arguments += " --memory-accounting";
        var (exit, output) = await Host.RunHostAsync(arguments, cancellationToken, accountingOverride: environment);
        _ = await Assert.That(exit).IsEqualTo(success ? 0 : 1);
        if (success)
        {
            _ = await Assert.That(output).Contains("Configuration: valid", StringComparison.Ordinal);
        }
        else
        {
            _ = await Assert.That(output).Contains("Memory-pressure eviction requires memory accounting", StringComparison.Ordinal);
            _ = await Assert.That(output).DoesNotContain("Configuration: valid", StringComparison.Ordinal);
        }
    }

    /// <summary>Verifies doctor honors the replication opt-in passed on the command line.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorHonorsReplicationOptInFlag(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-optin");
        var settingsPath = await WriteSettingsAsync(dir, 3, cancellationToken, false);

        var (refused, reason) = await Host.RunDoctorAsync(settingsPath, null, true, cancellationToken);
        _ = await Assert.That(refused).IsEqualTo(1);
        _ = await Assert.That(reason).Contains("Dynamic clustering requires replication", StringComparison.Ordinal);
        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, null, true, cancellationToken, true);
        _ = await Assert.That(exitCode).IsEqualTo(0);
        _ = await Assert.That(output).Contains("[Squirix.Server] Doctor", StringComparison.Ordinal);
    }

    /// <summary>Verifies doctor without a data directory reads catalog metadata in the default data directory hosting uses and exits with code 1.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorReportsDefaultDirMismatch(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-default-mismatch");
        var settingsPath = await WriteSettingsAsync(dir, 3, cancellationToken, withDataDirectory: false);
        var testRoot = Path.Join(dir, "root");
        var dataDir = Path.GetFullPath(Path.Join(testRoot, ClusterId, "n1"));
        _ = Directory.CreateDirectory(dataDir);
        _ = await WriteCatalogAsync(dataDir, true, cancellationToken);

        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, null, true, cancellationToken, testRoot: testRoot);

        _ = await Assert.That(exitCode).IsEqualTo(1);
        _ = await Assert.That(output).Contains($"  Persistence: enabled (data dir: {dataDir}, default)", StringComparison.Ordinal);
        _ = await Assert.That(output).Contains("fingerprint MISMATCH", StringComparison.Ordinal);
        _ = await Assert.That(output).Contains(MismatchError, StringComparison.Ordinal);
    }

    /// <summary>Verifies doctor reports an empty RF&gt;1 data directory as not activated and exits with code 0.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorReportsEmptyDataDirectory(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-empty");
        var settingsPath = await WriteSettingsAsync(dir, 3, cancellationToken);
        _ = Directory.CreateDirectory(Path.Join(dir, "data"));

        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, null, true, cancellationToken);

        _ = await Assert.That(exitCode).IsEqualTo(0);
        _ = await Assert.That(output).Contains("  Replication: not activated", StringComparison.Ordinal);
        _ = await Assert.That(output).DoesNotContain("Error:", StringComparison.Ordinal);
    }

    /// <summary>Verifies doctor without a data directory inspects an empty default data directory and exits with code 0.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorReportsEmptyDefaultDir(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-default-empty");
        var settingsPath = await WriteSettingsAsync(dir, 3, cancellationToken, withDataDirectory: false);
        var testRoot = Path.Join(dir, "root");
        var dataDir = Path.GetFullPath(Path.Join(testRoot, ClusterId, "n1"));

        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, null, true, cancellationToken, testRoot: testRoot);

        _ = await Assert.That(exitCode).IsEqualTo(0);
        _ = await Assert.That(output).Contains($"  Persistence: enabled (data dir: {dataDir}, default)", StringComparison.Ordinal);
        _ = await Assert.That(output).Contains("  Data directory access: read-only inspection", StringComparison.Ordinal);
        _ = await Assert.That(Directory.Exists(dataDir)).IsFalse();
        _ = await Assert.That(output).Contains("  Replication: not activated", StringComparison.Ordinal);
        _ = await Assert.That(output).DoesNotContain("Error:", StringComparison.Ordinal);
    }

    /// <summary>The offline command must not create or overwrite a probe before refusing unknown data.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorPreservesUnrecognizedVolume(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-unknown");
        var settings = await WriteSettingsAsync(dir, 3, cancellationToken);
        var data = Directory.CreateDirectory(Path.Join(dir, "data"));
        var probe = Path.Join(data.FullName, ".squirix-doctor-probe");
        await File.WriteAllTextAsync(probe, "preserve", cancellationToken);

        var (exit, output) = await Host.RunDoctorAsync(settings, null, true, cancellationToken);
        _ = await Assert.That(exit).IsEqualTo(1);
        _ = await Assert.That(output).Contains("Missing range cluster descriptor", StringComparison.Ordinal);
        _ = await Assert.That(await File.ReadAllTextAsync(probe, cancellationToken)).IsEqualTo("preserve");
        _ = await Assert.That(data.GetFileSystemInfos().Length).IsEqualTo(1);
    }

    /// <summary>Verifies doctor reports a group fingerprint disagreeing with settings and exits with code 1.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorReportsFingerprintMismatch(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-mismatch");
        var settingsPath = await WriteSettingsAsync(dir, 3, cancellationToken);
        var dataDir = Path.Join(dir, "data");
        _ = Directory.CreateDirectory(dataDir);
        var expectedHex = await WriteCatalogAsync(dataDir, true, cancellationToken);
        var wrong = new string('0', 64);

        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, null, true, cancellationToken);

        _ = await Assert.That(exitCode).IsEqualTo(1);
        _ = await Assert.That(output).Contains("fingerprint MISMATCH", StringComparison.Ordinal);
        _ = await Assert.That(output).Contains(wrong, StringComparison.Ordinal);
        _ = await Assert.That(output).Contains(expectedHex, StringComparison.Ordinal);
        _ = await Assert.That(output).Contains(MismatchError, StringComparison.Ordinal);
        _ = await Assert.That(output.IndexOf("  Configuration: valid", StringComparison.Ordinal)).IsBetween(0, output.IndexOf("genesis fingerprint:", StringComparison.Ordinal));
    }

    /// <summary>Verifies doctor reports durable group term, commit, and apply lag.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorReportsGroupCommitLag(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-lag");
        var settingsPath = await WriteSettingsAsync(dir, 3, cancellationToken);
        var dataDir = Path.Join(dir, "data");
        _ = Directory.CreateDirectory(dataDir);
        var expected = await WriteCatalogAsync(dataDir, false, cancellationToken);

        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, null, true, cancellationToken);

        _ = await Assert.That(exitCode).IsEqualTo(0);
        _ = await Assert.That(output).Contains(
            "group 'cluster-catalog': term 9 commit 10 applied 7 apply-lag 3 fingerprint match generation match member complete",
            StringComparison.Ordinal);
        _ = await Assert.That(output).Contains($"genesis fingerprint: {expected}", StringComparison.Ordinal);
        _ = await Assert.That(output).DoesNotContain("Error:", StringComparison.Ordinal);
    }

    /// <summary>Verifies doctor reports inactive replication when persistence is disabled.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorReportsInactiveReplication(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-inactive");
        var settingsPath = await WriteSettingsAsync(dir, 1, cancellationToken);

        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, null, false, cancellationToken);

        _ = await Assert.That(exitCode).IsEqualTo(0);
        _ = await Assert.That(output).Contains("[Squirix.Server] Doctor", StringComparison.Ordinal);
        _ = await Assert.That(output).Contains("Replication: not activated (persistence disabled)", StringComparison.Ordinal);
    }

    /// <summary>Verifies doctor reports unstamped RF=1 journal state under an RF&gt;1 configuration and exits with code 1.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorReportsRfOneJournalState(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-rf1");
        var settingsPath = await WriteSettingsAsync(dir, 3, cancellationToken);
        var dataDir = Path.Join(dir, "data");
        _ = Directory.CreateDirectory(dataDir);
        await File.WriteAllBytesAsync(Path.Join(dataDir, $"{FilePrefixes.Journal}000001{FileExtensions.Journal}"), [1], cancellationToken);

        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, null, true, cancellationToken);

        _ = await Assert.That(exitCode).IsEqualTo(1);
        _ = await Assert.That(output).Contains("Standalone journal cannot be opened as a cluster.", StringComparison.Ordinal);
        _ = await Assert.That(output).Contains(MismatchError, StringComparison.Ordinal);
    }

    /// <summary>Verifies doctor reports a stamped data directory under an RF=1 configuration as the startup refusal and exits with code 1.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorReportsRfOneOnStampedDir(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-rf1-stamped");
        var settingsPath = await WriteSettingsAsync(dir, 1, cancellationToken);
        var dataDir = Path.Join(dir, "data");
        _ = Directory.CreateDirectory(dataDir);
        await new ActivatedTopologyStampStore(dataDir).PublishAsync(
            new ActivatedTopologyStamp { Generation = 5, Fingerprint = new ReadOnlyMemory<byte>(new byte[32]), ReplicaCount = 2 },
            cancellationToken);

        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, dataDir, true, cancellationToken);

        _ = await Assert.That(exitCode).IsEqualTo(1);
        _ = await Assert.That(output).Contains("Legacy topology stamp found. Use a fresh volume.", StringComparison.Ordinal);
        _ = await Assert.That(output).Contains(MismatchError, StringComparison.Ordinal);
    }

    /// <summary>Verifies doctor rejects a cluster with failover and quorum reads disabled.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DoctorSeesFailoverSwitches(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-doctor-cmd-failover");
        var settingsPath = await WriteSettingsAsync(dir, 3, cancellationToken, failover: false);
        var (exitCode, output) = await Host.RunDoctorAsync(settingsPath, null, true, cancellationToken);
        _ = await Assert.That(exitCode).IsEqualTo(1);
        _ = await Assert.That(output).Contains("Dynamic clustering requires replication, automatic failover and quorum reads.", StringComparison.Ordinal);
    }

    /// <summary>Verifies the host help lists the replication opt-in switch.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task HelpListsReplicationOptInSwitch(CancellationToken cancellationToken)
    {
        var (exitCode, output) = await Host.RunHostAsync($"exec \"{await Host.FindHostDllAsync()}\" help", cancellationToken);
        _ = await Assert.That(exitCode).IsEqualTo(0);
        _ = await Assert.That(output).Contains("--enable-replication", StringComparison.Ordinal);
    }

    /// <summary>Verifies run refuses a dynamic cluster without replication enabled.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RunRefusesWithoutOptIn(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-run-nooptin");
        var settingsPath = Path.Join(dir, "appsettings.json");
        const string json = "{\"Squirix\":{\"Cluster\":{\"NodeId\":\"n1\",\"Uri\":\"https://localhost:6001\",\"ReplicaCount\":3," +
                            "\"PersistenceEnabled\":true,\"ReplicationEnabled\":false,\"AutomaticFailoverEnabled\":true,\"QuorumReadsEnabled\":true," +
                            "\"GenesisManifestPath\":\"genesis.json\"}}}";
        await File.WriteAllTextAsync(settingsPath, json, cancellationToken);

        var (exitCode, output) = await Host.RunHostAsync($"exec \"{await Host.FindHostDllAsync()}\" run --settings \"{settingsPath}\"", cancellationToken);
        _ = await Assert.That(exitCode).IsEqualTo(1);
        _ = await Assert.That(output).Contains("Dynamic clustering requires replication", StringComparison.Ordinal);
    }

    /// <summary>Verifies validate-config refuses automatic failover without quorum reads and names the settings keys to set.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ValidateConfigRefusesHalfPair(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("squirix-validate-config-half-pair");
        var settingsPath = Path.Join(dir, "appsettings.json");
        const string json = "{\"Squirix\":{\"Cluster\":{\"ClusterId\":\"c1\",\"NodeId\":\"n1\",\"Uri\":\"https://localhost:6001\",\"ReplicaCount\":3,\"PersistenceEnabled\":true," +
                            "\"AutomaticFailoverEnabled\":true," + "\"ReplicationEnabled\":true,\"QuorumReadsEnabled\":false}}}";
        await File.WriteAllTextAsync(settingsPath, json, cancellationToken);

        var (exitCode, output) = await Host.RunHostAsync($"exec \"{await Host.FindHostDllAsync()}\" validate-config --settings \"{settingsPath}\"", cancellationToken);

        _ = await Assert.That(exitCode).IsEqualTo(1);
        _ = await Assert.That(output).Contains(TopologyValidator.AutomaticFailoverRequiresQuorumReads, StringComparison.Ordinal);
    }

    private static async Task<string> WriteCatalogAsync(string dir, bool mismatch, CancellationToken token)
    {
        var voters = new[] { Voter("n1"), Voter("n2"), Voter("n3") };
        var manifest = new GenesisManifest(GenesisManifest.RangeVersion, Cluster, [.. voters])
        {
            InitialGroups = 1,
            PlacementBudget = new RangePlacementBudget(1, 3, 256, 3, 2, [Host(voters[0]), Host(voters[1]), Host(voters[2])]),
        }.Canonicalize();
        using var volume = await RangeVolume.OpenAsync(dir, manifest.ClusterId, token);
        dir = volume.DataDirectory;
        var file = await new CatalogGenesisStore(dir).AuthorizeAsync("n1", manifest, token);
        var members = CatalogMembership.Bootstrap(manifest, 1);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], [])
        {
            Budget = manifest.PlacementBudget,
            NamespaceQuota = RangeNamespaceQuota.From(manifest),
        };
        var checkpoint = new CatalogCheckpoint(manifest.ClusterId, 1, members) { Ranges = new RangeCatalogState(0, [], metadata) };
        await new CatalogCheckpointStore(dir, rangeFormat: true).WriteAsync(checkpoint, token);
        var digest = mismatch ? new byte[32] : Convert.FromHexString(file.Digest);
        const string group = CatalogLogCommand.GroupId;
        var meta = new GroupLogMetadata(group, digest, 1, 9, string.Empty, 10, 7, GroupMemberState.Complete, false);
        _ = Directory.CreateDirectory(GroupStoragePaths.GetGroupDirectory(dir, group));
        await GroupMetadataFile.WriteAsync(GroupStoragePaths.GetMetadataPath(dir, group), in meta, token);
        return file.Digest;

        static CatalogNodeIdentity Voter(string id)
        {
            return new CatalogNodeIdentity(id, Guid.NewGuid(), new Uri($"https://{id}:5001"), new Uri($"https://{id}:6001"), new Uri($"rediss://{id}:7001"));
        }

        static RangePlacementBudgetHost Host(CatalogNodeIdentity node)
        {
            return new RangePlacementBudgetHost(
                node.NodeId,
                node.Incarnation,
                node.NodeId,
                node.NodeId,
                true,
                64,
                32,
                new RangePlacementResources(100, 100, 100, 100, 100),
                default,
                new RangePlacementResources(1, 1, 1, 1, 1));
        }
    }

    private static async Task<string> WriteSettingsAsync(
        string dir,
        int replicaCount,
        CancellationToken cancellationToken,
        bool replicationEnabled = true,
        bool withDataDirectory = true,
        bool failover = true)
    {
        var uriA = GetNextHttpUri();
        var dataDir = Path.Join(dir, "data").Replace('\\', '/');
        var dataDirectory = withDataDirectory ? $",\"DataDirectory\":\"{dataDir}\"" : string.Empty;
        var persistence = replicaCount > 1 ? $",\"PersistenceEnabled\":true{dataDirectory}" : string.Empty;
        if (replicationEnabled && replicaCount > 1)
            persistence += ",\"ReplicationEnabled\":true";

        var switches = replicaCount > 1 && failover ? ",\"AutomaticFailoverEnabled\":true,\"QuorumReadsEnabled\":true" : string.Empty;
        var json =
            $"{{\"Squirix\":{{\"Cluster\":{{\"ClusterId\":\"{ClusterId}\",\"NodeId\":\"n1\",\"Uri\":\"{uriA.AbsoluteUri}\",\"ReplicaCount\":{replicaCount}{persistence}{switches}}}}}}}";
        var path = Path.Join(dir, "appsettings.json");
        await File.WriteAllTextAsync(path, json, cancellationToken);
        return path;
    }

    private static class Host
    {
        internal static async Task<string> FindHostDllAsync()
        {
            var directory = AppContext.BaseDirectory;
            while (directory != null)
            {
                if (File.Exists(Path.Join(directory, "squirix.slnx")))
                    break;

                directory = Directory.GetParent(directory)?.FullName;
            }

            if (directory == null)
                throw new InvalidOperationException("Repository root was not found.");

            var config = AppContext.BaseDirectory.Contains($"{Path.DirectorySeparatorChar}Release{Path.DirectorySeparatorChar}", StringComparison.Ordinal) ? "Release" : "Debug";
            var hostDll = Path.Join(directory, "src", "squirix.server.host", "bin", config, PathKit.GetTargetFrameworkDirectory(), "Squirix.Server.Host.dll");
            _ = await Assert.That(File.Exists(hostDll)).IsTrue().Because($"Server host binary was not found at '{hostDll}'.");
            return hostDll;
        }

        internal static async Task<(int ExitCode, string Output)> RunDoctorAsync(
            string settingsPath,
            string? dataDir,
            bool persist,
            CancellationToken cancellationToken,
            bool enableReplication = false,
            string? testRoot = null)
        {
            var hostDll = await FindHostDllAsync();
            var arguments = $"exec \"{hostDll}\" doctor --settings \"{settingsPath}\"";
            if (dataDir != null)
                arguments += $" --data-dir \"{dataDir}\"";
            if (persist)
                arguments += " --persist";
            if (enableReplication)
                arguments += " --enable-replication";
            return await RunHostAsync(arguments, cancellationToken, testRoot);
        }

        internal static async Task<(int ExitCode, string Output)> RunHostAsync(
            string arguments,
            CancellationToken cancellationToken,
            string? testRoot = null,
            string? accountingOverride = null)
        {
            var dotnetPath = ResolveDotnetPath() ?? "dotnet";
            var info = new ProcessStartInfo(dotnetPath, arguments)
            {
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };

            // The child inherits this process's SQUIRIX_TEST_ROOT; a test that inspects the default data directory pins its own.
            if (testRoot != null)
                info.Environment["SQUIRIX_TEST_ROOT"] = testRoot;

            if (accountingOverride == null)
                _ = info.Environment.Remove("SQUIRIX_MEMORY_PRESSURE_ACCOUNTING_ENABLED");
            else
                info.Environment["SQUIRIX_MEMORY_PRESSURE_ACCOUNTING_ENABLED"] = accountingOverride;

            var started = Process.Start(info);
            using var process = await Assert.That(started).IsNotNull();
            var outputTask = process.StandardOutput.ReadToEndAsync(cancellationToken);
            var errorsTask = process.StandardError.ReadToEndAsync(cancellationToken);
            await process.WaitForExitAsync(cancellationToken);
            var output = await outputTask;
            var errors = await errorsTask;
            return (process.ExitCode, output + errors);
        }

        private static string? ResolveDotnetPath()
        {
            var dotnetRoot = Environment.GetEnvironmentVariable("DOTNET_ROOT");
            if (!string.IsNullOrWhiteSpace(dotnetRoot))
            {
                var dotnetRootCandidate = Path.Join(dotnetRoot, OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet");
                if (File.Exists(dotnetRootCandidate))
                    return Path.GetFullPath(dotnetRootCandidate);
            }

            var processPath = Environment.ProcessPath;
            if (!string.IsNullOrWhiteSpace(processPath))
            {
                var processFileName = Path.GetFileName(processPath);
                if (string.Equals(processFileName, "dotnet", StringComparison.OrdinalIgnoreCase) ||
                    string.Equals(processFileName, "dotnet.exe", StringComparison.OrdinalIgnoreCase))
                    return Path.GetFullPath(processPath);
            }

            var pathValue = Environment.GetEnvironmentVariable("PATH");
            if (string.IsNullOrWhiteSpace(pathValue))
                return null;

            var executableName = OperatingSystem.IsWindows() ? "dotnet.exe" : "dotnet";
            foreach (var segment in pathValue.Split(Path.PathSeparator, StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                var pathCandidate = Path.Join(segment, executableName);
                if (File.Exists(pathCandidate))
                    return Path.GetFullPath(pathCandidate);
            }

            return null;
        }
    }
}
