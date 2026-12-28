using System;
using System.Security.Cryptography.X509Certificates;
using Squirix.Server.Adapters.Wire.Replication;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.UnitTests.Support;

namespace Squirix.Server.UnitTests.Adapters.Wire.Replication;

internal static class ServiceAdapterHost
{
    [Immutable]
    internal sealed class AdapterFixture : IDisposable
    {
        private readonly MtlsTestCertificateBundle _bundle;
        private readonly IDisposable _material;

        internal AdapterFixture(
            SquirixReplicationServiceAdapter adapter,
            MtlsOptions mtls,
            MtlsTestCertificateBundle bundle,
            X509Certificate2 peerCertificate,
            MtlsCertificate material)
        {
            Adapter = adapter;
            Mtls = mtls;
            NodeCertificate = peerCertificate;
            _bundle = bundle;
            _material = material;
        }

        internal SquirixReplicationServiceAdapter Adapter { get; }

        internal MtlsOptions Mtls { get; }

        internal X509Certificate2? NodeCertificate { get; }

        public void Dispose()
        {
            _material.Dispose();
            NodeCertificate?.Dispose();
            _bundle.Dispose();
        }

        internal PeerCallContext CreateHttpContext()
        {
            return new PeerCallContext
            {
                LocalPort = Mtls.InternalListenPort,
                ClientCertificate = NodeCertificate,
                InternalListener = true,
            };
        }
    }
}
