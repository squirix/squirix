#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Threading;

const string e2e = "tests/squirix.e2e.tests/Squirix.E2ETests.csproj";
var suites = new Dictionary<string, (string Project, string Filter, bool Https)>(StringComparer.Ordinal)
{
    ["unit"] = ("tests/squirix/squirix.unit-tests/Squirix.UnitTests.csproj", string.Empty, false),
    ["caching-unit"] = ("tests/squirix.extensions.caching/squirix.extensions.caching.unit-tests/Squirix.Extensions.Caching.UnitTests.csproj", string.Empty, false),
    ["client-integration"] = ("tests/squirix/squirix.integration-tests/Squirix.IntegrationTests.csproj", string.Empty, false),
    ["server-unit"] = ("tests/squirix.server/squirix.server.unit-tests/Squirix.Server.UnitTests.csproj", "/*/*/*/*[Suite!=Stress]", true),
    ["server-integration"] = ("tests/squirix.server/squirix.server.integration-tests/Squirix.Server.IntegrationTests.csproj", string.Empty, true),
    ["smoke"] = (e2e, "/*/*/*/*[Suite=Smoke]", true),
    ["dynamic-process"] = (e2e, "/*/*/*/*[Suite=DynamicProcess]", true),
    ["dynamic-metadata"] = (e2e, "/*/*/DynamicMetadataReplacementTests/*", true),
    ["dynamic-hosting"] = (
        "tests/squirix.server/squirix.server.integration-tests/Squirix.Server.IntegrationTests.csproj",
        "/*/*/(CatalogElectionHostingTests)|(CatalogHandoffElectionHostingTests)|(CatalogHandoffRecoveryHostingTests)|(CatalogHandoffTrafficHostingTests)|(CatalogHandoffRaceHostingTests)|(CatalogLearnerHostingTests)|(CatalogPreferredLeaderHostingTests)|(CatalogMetadataJointHostingTests)|(CatalogMetadataReplacementHostingTests)|(CatalogRespDiscoveryHostingTests)|(CatalogSnapshotHostingTests)|(CatalogSourceHandoffHostingTests)|(DynamicPartitionHostingTests)/*",
        true),
    ["e2e-single-node"] = (e2e, "/*/Squirix.E2ETests.Cache.SingleNode*/*/*[Suite!=Stress]", true),
    ["e2e-multi-node"] = (e2e, "/*/(*)&(!Squirix.E2ETests.Cache.SingleNode*)&(!Squirix.E2ETests.Cache.MultiNode.Failover*)&(!Squirix.E2ETests.Smoke*)/(!DynamicProcessTests)/*[Suite!=Stress]", true),
    ["e2e-failover"] = (e2e, "/*/Squirix.E2ETests.Cache.MultiNode.Failover*/(!ProcessChaosTests)/*[Suite!=Stress]", true),
    ["protocol-model"] = ("tests/squirix.protocol-model/squirix.protocol-model.tests/Squirix.ProtocolModel.Tests.csproj", string.Empty, false),
};

// Each Windows runner hosts one disk-intensive cluster at a time. Derive the remainder from
// the same fixture lists so a new fixture always runs, even before it gets a dedicated runner.
var windows = new Dictionary<string, string[]>(StringComparer.Ordinal)
{
    ["windows-recovery"] = ["CatalogHandoffRecoveryHostingTests", "CatalogHandoffElectionHostingTests"],
    ["windows-traffic"] = ["CatalogHandoffRaceHostingTests", "CatalogHandoffTrafficHostingTests"],
    ["windows-election"] = ["RangeHandoffElectionTests", "CatalogElectionHostingTests", "CatalogPreferredLeaderHostingTests", "BinaryTransportTests", "ReplicatedEntrySizeTests"],
    ["windows-storage"] = ["StateTransferTests", "LeaderLogLimitTests", "GroupLogCompactionTests", "FollowerLogCompactionTests", "WipedNodeTests"],
};
var excluded = new List<string>();
var (serverProject, _, serverHttps) = suites["server-integration"];
foreach (var (shard, fixtures) in windows)
{
    foreach (var fixture in fixtures)
        excluded.Add($"(!{fixture})");
    suites.Add(shard, (serverProject, $"/*/*/({string.Join(")|(", fixtures)})/*", serverHttps));
}

suites.Add("windows-other", (serverProject, $"/*/*/{string.Join('&', excluded)}/*", serverHttps));
string[] light = ["unit", "caching-unit", "client-integration", "protocol-model", "smoke", "e2e-single-node"];

// TUnit excludes explicit tests when a filter also matches ordinary tests. Run them in a separate host.
string[] multiNode = ["e2e-multi-node", "dynamic-process"];
string[] correctness = ["dynamic-process", "dynamic-metadata"];
var groups = new Dictionary<string, string[]>(StringComparer.Ordinal)
{
    ["light"] = light,
    ["dynamic-correctness"] = correctness,
    ["dynamic-cluster"] = [.. correctness, "dynamic-hosting"],
    ["e2e-multi-node"] = multiNode,
    ["light-e2e"] = [.. light, .. multiNode],
    ["server-unit-failover"] = ["server-unit", "e2e-failover"],
    ["server-unit-e2e"] = ["server-unit", .. multiNode, "e2e-failover"],
    ["e2e-cluster"] = [.. multiNode, "e2e-failover"],
    ["desktop-integration"] = ["unit", "caching-unit", "client-integration", "e2e-single-node", "server-integration"],
    ["windows-desktop"] = ["unit", "caching-unit", "client-integration", "e2e-single-node", "windows-other"],
    ["arm-client"] = ["unit", "caching-unit", "client-integration", "protocol-model", "e2e-single-node", .. multiNode, "e2e-failover"],
    ["arm-server"] = ["server-unit", "server-integration"],
};

var suite = args.Length == 0 ? string.Empty : args[0];
var names = groups.TryGetValue(suite, out var members) ? members : [suite];
var https = false;
foreach (var name in names)
{
    if (!suites.TryGetValue(name, out var run))
    {
        await Console.Error.WriteLineAsync($"Unsupported suite: {suite}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
        return 1;
    }

    https |= run.Https;
}

// GitHub preserves line endings inside multiline outputs.
const string delimiter = "RUNS";
var certificate = https ? "true" : "false";
await Console.Out.WriteAsync($"https_cert={certificate}\nruns<<{delimiter}\n".AsMemory(), CancellationToken.None).ConfigureAwait(false);
foreach (var name in names)
{
    var (project, filter, _) = suites[name];
    await Console.Out.WriteAsync($"{name}\t{project}\t{filter}\n".AsMemory(), CancellationToken.None).ConfigureAwait(false);
}

await Console.Out.WriteAsync($"{delimiter}\n".AsMemory(), CancellationToken.None).ConfigureAwait(false);
return 0;
