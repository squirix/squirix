using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Services;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Checks election registration with automatic failover disabled.</summary>
public sealed class ElectionFailoverTests : ElectionFailoverFixture
{
    /// <summary>Without automatic failover no election runs: the owner leads its group statically, as before.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FlagOffRegistersNoElection(CancellationToken cancellationToken)
    {
        await using var cluster = CreateCluster(
            [new ClusterNode(Nodes[0], GetNextHttpUri()), new ClusterNode(Nodes[1], GetNextHttpUri()), new ClusterNode(Nodes[2], GetNextHttpUri())]);
        var options = new IntegrationStartOptions { ReplicaCount = 3, UsePersistence = true, ExtraScope = "election-flag-off" };
        var host = await cluster.StartNodeAsync(OwnerId, options, cancellationToken);

        var electionRegistered = false;
        foreach (var service in host.GetServices<INodeService>())
            electionRegistered |= service is ReplicaElectionService;

        _ = await Assert.That(electionRegistered).IsFalse();
        _ = await Assert.That(host.GetRequiredService<ReplicaGroupCommitters>().Leads(OwnerId)).IsTrue();
        _ = await Assert.That(host.GetRequiredService<ReplicaGroupRegistry>().StateFor(OwnerId).IsElectionDriven).IsFalse();
    }
}
