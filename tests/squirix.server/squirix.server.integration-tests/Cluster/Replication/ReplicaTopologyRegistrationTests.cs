using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>DI registration coverage for RF=1 planning vs network replication transport.</summary>
public sealed class ReplicaTopologyRegistrationTests : NodeIntegrationTestBase
{
    /// <summary>Peer order does not change the topology fingerprint.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PeerOrderDoesNotChangeFingerprint(CancellationToken cancellationToken)
    {
        var nodeA = new ClusterNode("n1", GetNextHttpUri());
        var nodeB = new ClusterNode("n2", GetNextHttpUri());
        await using var cluster = CreateCluster([nodeA, nodeB]);

        var hostAb = await cluster.StartNodeAsync("n1", cancellationToken: cancellationToken);
        var fingerprintAb = FingerprintOf(hostAb);
        await cluster.StopNodeAsync("n1");

        // The same node restarted against the reversed peer order.
        var hostBa = await cluster.StartNodeAsync(nodeA, [nodeB, nodeA], cancellationToken: cancellationToken);
        var fingerprintBa = FingerprintOf(hostBa);

        _ = await Assert.That(fingerprintBa).IsEqualTo(fingerprintAb);
    }

    /// <summary>RF=1 keeps network replication disabled and does not enable internode mTLS on a standalone node.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RfOneSkipsReplicationTransport(CancellationToken cancellationToken)
    {
        await using var cluster = await StartClusterAsync("n1", cancellationToken: cancellationToken);
        var host = cluster["n1"];
        var featureState = host.GetRequiredService<FeatureState>();
        _ = await Assert.That(featureState.NetworkReplicationEnabled).IsFalse();
        _ = await Assert.That(host.HasInterNodeMtlsListener).IsFalse();
        var material = host.GetRequiredService<MtlsCertificate>();
        _ = await Assert.That(material.Enabled).IsFalse();
        _ = host.GetRequiredService<IReplicaGroupLocator>();
    }

    private static string FingerprintOf(ITestNodeHost host) =>
        TopologyFingerprint.CreateFromTopology(host.GetRequiredService<TopologyOptions>(), host.GetRequiredService<MtlsOptions>()).ToString();
}
