using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.UnitTests.Support;

namespace Squirix.Server.UnitTests.Adapters.Wire.Replication;

/// <summary>Shared factory helpers for <see cref="SquirixReplicationServiceAdapterTests" />.</summary>
internal static class SquirixReplicationAdapterTestHelpers
{
    internal static async Task<ServiceAdapterHost.AdapterFixture> CreateAdapterAsync(CancellationToken cancellationToken)
    {
        var topology = CreateTopology();
        var mtls = new MtlsOptions { InternalListenPort = 6001 };
        var bundle = await MtlsTestCertificateFactory.CreateAsync(cancellationToken);
        var peerCertificate = MtlsTestCertificateFactory.CreatePeerCertificate(bundle.Ca, "node-a");
        var material = MtlsCertificate.Create(peerCertificate, bundle.Ca);
        return new ServiceAdapterHost.AdapterFixture(
            new SquirixReplicationServiceAdapter(topology, mtls, ReplicationPeers.Create(topology, material, TimeProvider.System)),
            mtls,
            bundle,
            peerCertificate,
            material);
    }

    internal static TopologyOptions CreateTopology(bool automaticFailoverEnabled = false) =>
        new(new ServerPeer { NodeId = "node-a", Uri = new Uri("https://localhost:6001") }) { AutomaticFailoverEnabled = automaticFailoverEnabled };

    internal static EnvelopeHeader CreateValidHeader(string senderNodeId = "node-a") => new()
    {
        SchemaVersion = EnvelopeSchema.Version,
        SenderNodeId = senderNodeId,
        LeaderNodeId = senderNodeId,
        Term = 7,
    };
}
