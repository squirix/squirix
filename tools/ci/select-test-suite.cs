#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Threading;

const string e2e = "tests/squirix.e2e.tests/Squirix.E2ETests.csproj";
var suite = args.Length == 0 ? string.Empty : args[0];

// Keep scheduled, manual and dedicated nightly suites complete.
var eventName = Environment.GetEnvironmentVariable("GITHUB_EVENT_NAME");
var ordinaryCi = (string.Equals(eventName, "push", StringComparison.Ordinal)
    || string.Equals(eventName, "pull_request", StringComparison.Ordinal))
    && (string.Equals(suite, "ubuntu", StringComparison.Ordinal)
        || string.Equals(suite, "arm", StringComparison.Ordinal)
        || string.Equals(suite, "desktop", StringComparison.Ordinal));
var suites = new Dictionary<string, (string Project, string Filter, bool Https)>(StringComparer.Ordinal)
{
    ["unit"] = ("tests/squirix/squirix.unit-tests/Squirix.UnitTests.csproj", string.Empty, false),
    ["caching-unit"] = ("tests/squirix.extensions.caching/squirix.extensions.caching.unit-tests/Squirix.Extensions.Caching.UnitTests.csproj", string.Empty, false),
    ["client-integration"] = ("tests/squirix/squirix.integration-tests/Squirix.IntegrationTests.csproj", string.Empty, false),
    ["server-unit"] = ("tests/squirix.server/squirix.server.unit-tests/Squirix.Server.UnitTests.csproj", "/*/*/*/*[Suite!=Stress]", true),
    ["server-integration"] = (
        "tests/squirix.server/squirix.server.integration-tests/Squirix.Server.IntegrationTests.csproj",
        string.Empty,
        true),
    ["smoke"] = (e2e, "/*/*/*/*[Suite=Smoke]", true),
    ["dynamic-process"] = (e2e, "/*/*/*/*[Suite=DynamicProcess]", true),
    ["dynamic-metadata"] = (e2e, "/*/*/DynamicMetadataReplacementTests/*", true),
    ["dynamic-chaos"] = ("tests/squirix.chaos.tests/Squirix.ChaosTests.csproj", "/*/*/*/*[Suite=Chaos]", true),
    ["dynamic-hosting"] = (
        "tests/squirix.server/squirix.server.integration-tests/Squirix.Server.IntegrationTests.csproj",
        "/*/*/(CatalogElectionHostingTests)|(CatalogHandoffElectionHostingTests)|(CatalogHandoffRecoveryHostingTests)|(CatalogHandoffTrafficHostingTests)|(CatalogHandoffRaceHostingTests)|(CatalogLearnerHostingTests)|(CatalogPreferredLeaderHostingTests)|(CatalogMetadataJointHostingTests)|(CatalogMetadataReplacementHostingTests)|(CatalogRespDiscoveryHostingTests)|(CatalogSnapshotHostingTests)|(CatalogSourceHandoffHostingTests)|(DynamicPartitionHostingTests)/*",
        true),
    ["e2e-single-node"] = (e2e, "/*/Squirix.E2ETests.Cache.SingleNode*/*/*[Suite!=Stress]", true),
    ["e2e-multi-node"] = (e2e, "/*/(*)&(!Squirix.E2ETests.Cache.SingleNode*)&(!Squirix.E2ETests.Cache.MultiNode.Failover*)&(!Squirix.E2ETests.Smoke*)/(!DynamicProcessTests)/*[Suite!=Stress]", true),
    ["e2e-failover"] = (e2e, "/*/Squirix.E2ETests.Cache.MultiNode.Failover*/(!ProcessChaosTests)/*[Suite!=Stress]", true),
    ["protocol-model"] = ("tests/squirix.protocol-model/squirix.protocol-model.tests/Squirix.ProtocolModel.Tests.csproj", string.Empty, false),
};

// Explicit tests require a separate host even when all suites share a runner.
string[] client = ["unit", "caching-unit", "client-integration"];
string[] cluster = ordinaryCi
    ? ["e2e-multi-node", "e2e-failover"]
    : ["e2e-multi-node", "dynamic-process", "e2e-failover"];
string[] server = ordinaryCi
    ? ["server-unit", "server-integration"]
    : ["server-unit", "server-integration", "dynamic-chaos"];
string[] correctness = ["dynamic-process", "dynamic-metadata"];
var groups = new Dictionary<string, string[]>(StringComparer.Ordinal)
{
    ["ubuntu"] = [.. client, "protocol-model", "smoke", "e2e-single-node", .. cluster, .. server],
    ["arm"] = [.. client, "protocol-model", "e2e-single-node", .. cluster, .. server],
    ["desktop"] = [.. client, "e2e-single-node", .. cluster, .. server],
    ["dynamic-correctness"] = correctness,
    ["dynamic-hosting"] = ["dynamic-hosting", "dynamic-chaos"],
    ["dynamic-cluster"] = [.. correctness, "dynamic-hosting", "dynamic-chaos"],
    ["e2e-multi-node"] = ["e2e-multi-node", "dynamic-process"],
};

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
