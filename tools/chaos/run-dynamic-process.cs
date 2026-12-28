#!/usr/bin/env dotnet
#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable
#:include ../ci/ToolProcess.cs

using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Tools;

if (args is not [{ Length: 40 } revision] || !Array.TrueForAll(revision.ToCharArray(), Uri.IsHexDigit))
    throw new ArgumentException("Expected the full checked-out commit SHA.", nameof(args));

Environment.SetEnvironmentVariable("SQUIRIX_TEST_SERVER_HOST", "/app/server/Squirix.Server.Host.dll");
Environment.SetEnvironmentVariable("SQUIRIX_REQUIRE_LINUX_CHAOS", "1");
Environment.SetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS", "/results");
Environment.SetEnvironmentVariable("SQUIRIX_RESP_JOIN_PACE_MS", "0");
Environment.SetEnvironmentVariable("TESTINGPLATFORM_TELEMETRY_OPTOUT", "1");

var metadata = $$"""{"tested":"{{revision}}","runtime":"linux","workload":"dynamic-correctness-rf3-rf5"}""";
await File.WriteAllTextAsync("/results/revision.json", metadata, CancellationToken.None).ConfigureAwait(false);
await RunAsync("/*/*/*/*[Category=LinuxHandoff]", "6", "dynamic-linux-handoff.trx", true).ConfigureAwait(false);
await RunAsync("/*/*/*/*[Category=MetadataReplacement]", "1", "dynamic-linux-metadata-replacement.trx").ConfigureAwait(false);
await RunAsync("/*/*/DynamicClockProcessTests/ExpirySurvivesFastLeaderExit*", "2", "dynamic-linux-clock-expiry.trx").ConfigureAwait(false);
await RunAsync("/*/*/DynamicDiskProcessTests/ActivatedGroupRecoversAfterDiskLoss*", "2", "dynamic-linux-active-disk-loss.trx").ConfigureAwait(false);
await RunAsync("/*/*/DynamicLargeTransferTests/MovesMoreThanClosedSnapshotSize", "1", "dynamic-linux-large-transfer.trx").ConfigureAwait(false);
await RunAsync("/*/*/DynamicGenesisProcessTests/ChangedManifestCannotRebootstrap", "1", "dynamic-linux-conflicting-genesis.trx").ConfigureAwait(false);
await RunAsync("/*/*/DynamicGenesisProcessTests/RestartsAtGenesisPublicationBoundaries", "1", "dynamic-linux-genesis-publication.trx").ConfigureAwait(false);
await RunAsync("/*/*/DynamicPartitionProcessTests/AdmittedLeaderBehindPeerProxy*", "2", "dynamic-linux-proxy-partition.trx").ConfigureAwait(false);
RequireReport("rf3-metadata-replacement.json");
RequireReport("rf3-large-transfer.json");
foreach (var rf in new[] { 3, 5 })
{
    RequireReport($"rf{rf}-active-disk-loss.json");
    RequireReport($"rf{rf}-admitted-peer-partition.json");
    foreach (var phase in new[] { "before-restart", "after-restart" })
    {
        var suffix = string.Equals(phase, "before-restart", StringComparison.Ordinal) ? ".before-restart" : string.Empty;
        Environment.SetEnvironmentVariable("SQUIRIX_CHAOS_HISTORY", $"/results/{rf}-replicas-handoff{suffix}.history.json");
        await RunAsync("/*/*/ProcessChaosTests/SavedHistoryHasLegalOrder", "1", $"dynamic-linux-rf{rf}-{phase}-replay.trx").ConfigureAwait(false);
    }
}

static void RequireReport(string name)
{
    if (new FileInfo(Path.Join("/results", name)).Length == 0)
        throw new InvalidDataException($"Empty {name}");
}

static async Task RunAsync(string filter, string count, string report, bool sequential = false)
{
    string[] parallel = sequential ? ["--maximum-parallel-tests", "1"] : [];
    string[] command =
    [
        "exec", "/app/client/Squirix.ChaosTests.dll", "--treenode-filter", filter, .. parallel,
        "--minimum-expected-tests", count, "--zero-tests-policy", "strict",
        "--results-directory", "/results", "--report-trx", "--report-trx-filename", report,
    ];
    _ = await ToolProcess.RunAsync("dotnet", command).ConfigureAwait(false);
}
