using Squirix.Testing.ServerHosting.Support;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>With automatic failover on, the group of a stopped leader elects another leader, and the former leader rejoins it as a follower.</summary>
/// <remarks>
/// Every wait for a leader also checks, on each poll, that no two nodes hold authority in the same term: election safety holds throughout,
/// not only at the end.
/// </remarks>
public abstract class ElectionFailoverFixture : NodeIntegrationTestBase
{
    private protected const string OwnerId = "node-a";

    private protected static readonly string[] Nodes = [OwnerId, "node-b", "node-c"];
}
