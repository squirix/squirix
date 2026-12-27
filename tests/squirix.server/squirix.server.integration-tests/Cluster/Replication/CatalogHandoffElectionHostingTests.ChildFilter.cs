using System.Runtime.CompilerServices;
using Squirix.Server.IntegrationTests.Support;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks leader changes and voter recovery during a range handoff.</summary>
[ExecutionPriority(Priority.High)]
public sealed partial class CatalogHandoffElectionHostingTests : NodeIntegrationTestBase
{
    private static string ChildFilter([CallerMemberName] string scenario = "") => $"/*/*/{nameof(CatalogHandoffElectionHostingTests)}/{scenario}";
}
