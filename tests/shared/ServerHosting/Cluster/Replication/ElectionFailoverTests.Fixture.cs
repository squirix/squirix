using Squirix.Server.IntegrationTests.Support;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>With automatic failover on, the group of a stopped leader elects another leader, and the former leader rejoins it as a follower.</summary>
/// <remarks>
/// Every wait for a leader also checks, on each poll, that no two nodes hold authority in the same term: election safety holds throughout,
/// not only at the end.
/// </remarks>
public sealed partial class ElectionFailoverTests : NodeIntegrationTestBase
{
    private const string OwnerId = "node-a";

    private static readonly string[] Nodes = [OwnerId, "node-b", "node-c"];
}
