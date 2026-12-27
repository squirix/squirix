using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using System.Xml;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Architecture;

/// <summary>Checks shared binary contract sources and assembly-local wire contracts.</summary>
[Immutable]
public sealed class ServerWireArchitectureTests : ServerUnitTestBase
{
    private const string Networking = "Squirix.Server.Networking";
    private const string Scurry = Networking + ".Scurry";

    private static readonly string[] Targets = [Networking, Networking + ".Binary", Networking + ".Resp", Networking + ".Management", Networking + ".Peer", Scurry];

    /// <summary>Each protocol and the TCP listener are composed independently by the host.</summary>
    /// <param name="from">The network namespace under test.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(Networking)]
    [Arguments(Networking + ".Binary")]
    [Arguments(Networking + ".Resp")]
    [Arguments(Networking + ".Management")]
    [Arguments(Networking + ".Peer")]
    [Arguments(Scurry)]
    public async Task NetworkingNamespacesRemainIndependent(string from, CancellationToken cancellationToken)
    {
        var config = await File.ReadAllTextAsync(Path.Join(RepositoryPaths.FindRepositoryRoot(), "src", "squirix.server", "config.nsdepcop"), cancellationToken);
        var policy = new XmlDocument();
        policy.LoadXml(config);
        foreach (var to in Targets)
            await NamespacePolicy.AssertEdgeAsync(policy, from, to, IsDependencyDisallowed(from, to));
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.Adapters.Requests", from, true);
        await NamespacePolicy.AssertEdgeAsync(policy, "Squirix.Server.Node.Hosting", from, false);
    }

    /// <summary>Ensures both packages compile the shared cache wire encoding from the same source.</summary>
    [Test]
    public async Task ProjectsShareCacheWireEncoding()
    {
        const string include = @"..\shared\Squirix\Networking\Scurry\CacheMessages.g.cs";
        var serverIncludes = ServerArchitectureFixtures.GetServerProjectIndex().GetIncludes("Compile");
        var clientProject = await ServerArchitectureFixtures.LoadProjectAsync("src/squirix/Squirix.csproj");
        var clientIncludes = ServerArchitectureFixtures.ParseMsbuildProject(clientProject).GetIncludes("Compile");

        var serverItems = await Assert.That(serverIncludes).IsNotNull();
        var clientItems = await Assert.That(clientIncludes).IsNotNull();
        _ = await Assert.That(serverItems).Contains(include, StringComparer.Ordinal);
        _ = await Assert.That(clientItems).Contains(include, StringComparer.Ordinal);
    }

    /// <summary>Ensures wire messages remain internal to the package.</summary>
    [Test]
    public async Task WireMessagesAreInternal() => _ = await Assert.That(typeof(CacheEntryWire).IsPublic).IsFalse();

    private static bool IsDependencyDisallowed(string from, string to) => !string.Equals(from, to, StringComparison.Ordinal) &&
                                                                          !(string.Equals(to, Scurry, StringComparison.Ordinal) &&
                                                                            (string.Equals(from, Networking + ".Binary", StringComparison.Ordinal) || string.Equals(
                                                                                from,
                                                                                Networking + ".Peer",
                                                                                StringComparison.Ordinal)));
}
