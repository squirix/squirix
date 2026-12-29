using System;
using Squirix.Server.Composition;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>Replication-owned component registrations for replica placement and topology identity.</summary>
internal static class ServiceRegistration
{
    extension(NodeServices services)
    {
        /// <summary>Registers the replica locator and feature state.</summary>
        /// <param name="cluster">Cluster topology configuration.</param>
        /// <param name="foundationOnly">When <see langword="true" />, maps the closed replication service for transport tests without enabling RF&gt;1 mutations.</param>
        /// <param name="catalog">Whether the catalog supplies replica membership.</param>
        /// <returns><paramref name="services" /> for chaining.</returns>
        internal NodeServices AddSquirixClusterReplication(TopologyOptions cluster, bool foundationOnly = false, bool catalog = false)
        {
            if (!catalog)
                _ = services.Use<IReplicaGroupLocator>(new LocalGroup(cluster.NodeId));

            // Reaching registration with RF>1 means the activation guard already accepted the persistence
            // and mTLS prerequisites, so networking is activated; otherwise the host stays disabled.
            _ = services.Use(FeatureState.Resolve(cluster, foundationOnly));
            return services;
        }
    }

    private sealed class LocalGroup : IReplicaGroupLocator
    {
        private readonly string _nodeId;

        internal LocalGroup(string nodeId)
        {
            _nodeId = nodeId;
        }

        public int ReplicaCount => 1;

        public void GetReplicaGroup(string originalOwnerNodeId, Span<string> destination)
        {
            if (destination.Length != 1 || !string.Equals(originalOwnerNodeId, _nodeId, StringComparison.Ordinal))
                throw new ArgumentException("Standalone nodes have no remote groups.", nameof(originalOwnerNodeId));

            destination[0] = _nodeId;
        }
    }
}
