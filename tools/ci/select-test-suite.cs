#:property TargetFramework=net10.0
#:property PublishAot=false
#:property UseAppHost=false
#:property ImplicitUsings=disable

using System;
using System.Collections.Generic;
using System.Threading;

const string chaos = "tests/squirix.chaos.tests/Squirix.ChaosTests.csproj";
const string e2e = "tests/squirix.e2e.tests/Squirix.E2ETests.csproj";
var suite = args.Length == 0 ? string.Empty : args[0];

// Only Ubuntu runs Smoke separately, including fixtures outside the Smoke namespace.
const string multiNode = "/*/(*)&(!Squirix.E2ETests.Cache.SingleNode*)&(!Squirix.E2ETests.Cache.MultiNode.Failover*)&(!Squirix.E2ETests.Smoke*)/*/*";
var multiNodeFilter = string.Equals(suite, "ubuntu", StringComparison.Ordinal) ? multiNode + "[Suite!=Smoke]" : multiNode;

// Only Ubuntu .NET 10 contributes Chaos coverage to the manual and weekly Cobertura and Sonar reports.
var eventName = Environment.GetEnvironmentVariable("GITHUB_EVENT_NAME");
var chaosCoverage = string.Equals(suite, "ubuntu", StringComparison.Ordinal)
    && (args.Length < 2 || string.Equals(args[1], "net10.0", StringComparison.Ordinal))
    && (string.Equals(eventName, "schedule", StringComparison.Ordinal)
        || string.Equals(eventName, "workflow_dispatch", StringComparison.Ordinal));
var suites = new Dictionary<string, (string Project, string Filter, bool Https)>(StringComparer.Ordinal)
{
    ["unit"] = ("tests/squirix/squirix.unit-tests/Squirix.UnitTests.csproj", string.Empty, false),
    ["caching-unit"] = ("tests/squirix.extensions.caching/squirix.extensions.caching.unit-tests/Squirix.Extensions.Caching.UnitTests.csproj", string.Empty, false),
    ["client-integration"] = ("tests/squirix/squirix.integration-tests/Squirix.IntegrationTests.csproj", string.Empty, false),
    ["server-unit"] = ("tests/squirix.server/squirix.server.unit-tests/Squirix.Server.UnitTests.csproj", "/*/*/*/*", true),
    ["server-integration"] = (
        "tests/squirix.server/squirix.server.integration-tests/Squirix.Server.IntegrationTests.csproj",
        string.Empty,
        true),
    ["smoke"] = (e2e, "/*/*/*/*[Suite=Smoke]", true),
    ["dynamic-process"] = (chaos, "/*/*/*/*[Suite=DynamicProcess]", true),
    ["dynamic-metadata"] = (chaos, "/*/*/*/*[Category=MetadataReplacement]", true),
    ["deployment"] = (chaos, "/*/*/*/*[Category=Deployment]", true),
    ["client-chaos"] = (chaos, "/*/*/*/*[Suite=ClientChaos]", true),
    ["dynamic-chaos"] = (chaos, "/*/*/*/*[Suite=Chaos]", true),
    ["dynamic-hosting"] = (
        "tests/squirix.server/squirix.server.integration-tests/Squirix.Server.IntegrationTests.csproj",
        "/*/*/*/*[Category=CatalogHosting]",
        true),
    ["e2e-single-node"] = (e2e, "/*/Squirix.E2ETests.Cache.SingleNode*/*/*", true),
    ["e2e-multi-node"] = (e2e, multiNodeFilter, true),
    ["e2e-failover"] = (e2e, "/*/Squirix.E2ETests.Cache.MultiNode.Failover*/*/*", true),
    ["protocol-model"] = ("tests/squirix.protocol-model/squirix.protocol-model.tests/Squirix.ProtocolModel.Tests.csproj", string.Empty, false),
};

// Explicit tests require a separate host even when all suites share a runner.
string[] client = ["unit", "caching-unit", "client-integration"];
string[] cluster = ["e2e-multi-node", "e2e-failover"];
string[] server = ["server-unit", "server-integration"];
string[] platformChaos = ["dynamic-process", "dynamic-metadata", "client-chaos", "dynamic-chaos"];
var coverage = chaosCoverage ? platformChaos : [];
string[] correctness = ["dynamic-process", "dynamic-metadata", "deployment", "client-chaos"];
var groups = new Dictionary<string, string[]>(StringComparer.Ordinal)
{
    ["ubuntu"] = [.. client, "protocol-model", "smoke", "e2e-single-node", .. cluster, .. server, .. coverage],
    ["platform-chaos"] = platformChaos,
    ["arm"] = [.. client, "protocol-model", "e2e-single-node", .. cluster, .. server],
    ["desktop"] = [.. client, "e2e-single-node", .. cluster, .. server],
    ["dynamic-correctness"] = correctness,
    ["dynamic-hosting"] = ["dynamic-hosting", "dynamic-chaos"],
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
