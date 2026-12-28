using System;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ServerHosting.Cluster.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Exercises repeated catalog teardown in a pool with no spare ports.</summary>
[NotInParallel]
public sealed class CatalogListenPortTests
{
    /// <summary>Unbinding a listener keeps its reservation through restart. Teardown returns both kinds of port.</summary>
    [Test]
    public async Task ReusesPortsAcrossCatalogFixtures()
    {
        var (start, end) = ConsumerPortSlicer.Slice(HostPortRegion.IntegrationTests);
        using var search = new PortAllocator(start, end);
        var range = search.ReserveRange(4);
        foreach (var port in range)
            search.ReturnPort(port);

        using var pool = ListenPortPool.ForRange(range[0], range[^1]);
        for (var attempt = 0; attempt < 3; attempt++)
        {
            ClusterNode[] nodes = [new("n1", pool.HoldHttpUri()), new("n2", pool.HoldHttpUri())];
            var voter = Member(nodes[0], pool.AllocatePort());
            var applicant = Member(nodes[1], pool.AllocatePort());
            pool.ReleasePort(nodes[0].Uri.Port);
            pool.ReleasePort(nodes[1].Uri.Port);
            _ = NodeExceptionAssert.For<InvalidOperationException>().Throws(pool, static full => _ = full.AllocatePort());
            CatalogListenPorts.Return(pool, nodes, [voter], applicant);
        }

        _ = await Assert.That(pool.AllocatePort()).IsGreaterThanOrEqualTo(range[0]);
    }

    private static CatalogNodeIdentity Member(ClusterNode node, int respPort) => new(
        node.NodeId,
        Guid.NewGuid(),
        node.Uri,
        node.Uri,
        new UriBuilder("rediss", node.Uri.Host, respPort).Uri);
}
