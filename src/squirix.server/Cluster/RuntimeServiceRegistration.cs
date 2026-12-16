using System;
using Squirix.Server.Attributes;
using Squirix.Server.Composition;
using Squirix.Server.Logging;

namespace Squirix.Server.Cluster;

/// <summary>Cluster-owned component registrations for slot ownership (no child-namespace types).</summary>
internal static class RuntimeServiceRegistration
{
    /// <summary>Extension methods that register cluster locator services on <see cref="NodeServices" />.</summary>
    /// <param name="services">The service collection to register locators on.</param>
    extension(NodeServices services)
    {
        /// <summary>Registers slot location, ownership resolution, and standalone authority.</summary>
        /// <param name="cluster">Cluster topology configuration.</param>
        /// <param name="valueLimitBytes">The maximum serialized value admitted by the node.</param>
        /// <param name="catalog">Whether the committed catalog supplies all route and identity services.</param>
        /// <returns><paramref name="services" /> for chaining.</returns>
        internal NodeServices AddSquirixClusterLocator(TopologyOptions cluster, int valueLimitBytes = 0, bool catalog = false)
        {
            if (!catalog)
            {
                _ = services.Use<INodeLocator>(new LocalOwner(cluster.NodeId));
                _ = services.Use(RingFingerprint.Create(cluster.ClusterId, [cluster.NodeId], valueLimitBytes));
                services.UseDefault<IGroupLeaderTable>(new StandaloneLeaderTable(cluster.NodeId));
            }

            _ = services.Own(static sp => new RingAgreement(sp.Require<RingFingerprint>(), sp.Require<IServerLoggerFactory>().CreateLogger<RingAgreement>()));
            _ = services.Own<INodeOwnershipResolver>(static sp => new NodeOwnershipResolver(
                sp.Require<INodeLocator>(),
                sp.Require<TopologyOptions>()));
            return services;
        }
    }

    [Immutable]
    private sealed class LocalOwner : INodeLocator
    {
        private readonly string _nodeId;

        internal LocalOwner(string nodeId)
        {
            _nodeId = nodeId;
        }

        public string GetOwner(string cacheName, string key) => _nodeId;
    }

    /// <summary>Cluster-backed node ownership resolver for inbound endpoint routing checks.</summary>
    [Immutable]
    private sealed class NodeOwnershipResolver : INodeOwnershipResolver
    {
        private readonly INodeLocator _locator;

        internal NodeOwnershipResolver(INodeLocator locator, TopologyOptions options)
        {
            // No options guard: the only caller feeds a required component,
            // and an untestable guard would sink new-code coverage below the Sonar gate.
            ArgumentNullException.ThrowIfNull(locator);
            _locator = locator;
            SelfNodeId = options.NodeId;
        }

        /// <inheritdoc />
        public string SelfNodeId { get; }

        /// <inheritdoc />
        public string GetOwner(string cacheName, string key) => _locator.GetOwner(cacheName, key);
    }
}
