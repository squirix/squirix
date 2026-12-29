using System;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.ClusterRuntime.Transport;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Networking.Scurry;
using Squirix.Server.Node.Observability;

namespace Squirix.Server.Node.Hosting;

/// <summary>Transport-owned component registrations for native peer client pooling.</summary>
internal static class ServiceRegistration
{
    extension(NodeServices services)
    {
        /// <summary>Registers internode client pool and ownership interceptors.</summary>
        /// <param name="cluster">Cluster topology configuration.</param>
        /// <param name="callPolicyFactory">Optional per-endpoint call policy factory.</param>
        /// <param name="maxInFlight">Entry node maximum in-flight operations that sizes the per-owner forwarding permits.</param>
        /// <returns><paramref name="services" /> for chaining.</returns>
        internal NodeServices AddSquirixClusterTransport(TopologyOptions cluster, Func<string, ServerCallPolicy>? callPolicyFactory, int maxInFlight)
        {
            _ = services.Own(sp => new ServerCallCorrelation(sp.Require<IServerLoggerFactory>().CreateLogger<ServerCallCorrelation>(), cluster.NodeId));

            _ = services.Own(sp =>
            {
                var certificate = sp.Require<MtlsCertificate>();
                var mtlsOptions = sp.Require<MtlsOptions>();
                var interNodeMtlsEnabled = certificate.Enabled;
                return new ServerClientPool(
                    cluster.Peers,
                    new ServerClientPoolArgs
                    {
                        PolicyFactory = callPolicyFactory ?? (peer => ForwardingCallPolicyDefaults.Create(
                            sp.Require<ServerCallPolicyInstrumentation>(),
                            peer,
                            maxInFlight,
                            sp.Require<TimeProvider>())),

                        // The shutdown budget runs on the system clock, so a host clock that never advances cannot park a dispose.
                        TimeProvider = TimeProvider.System,
                        ForwardConnectTimeout = cluster.ForwardConnectTimeout,
                        RingFingerprint = sp.Require<RingFingerprint>().Value,
                        MtlsOptions = mtlsOptions,
                        Certificate = certificate,
                        InterNodeMtlsEnabled = interNodeMtlsEnabled,
                        SocketOptions = sp.Find<Func<string, PeerSocketOptions>>(),
                        ObserveExchange = sp.Find<Action<PeerExchangeTiming>>(),
                    },
                    sp.Require<ServerClientPoolMetrics>(),
                    sp.Require<IServerLoggerFactory>().CreateLogger<ServerClientPool>(),
                    sp.Require<IServerLoggerFactory>().CreateLogger<PeerHandshakeVerifier>());
            });

            _ = services.Own<IServerClientPool>(static sp => sp.Require<ServerClientPool>());
            return services;
        }
    }
}
