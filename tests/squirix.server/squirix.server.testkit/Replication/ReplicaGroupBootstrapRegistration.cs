using System;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Node.Services;

namespace Squirix.Server.TestKit.Replication;

/// <summary>Registers the first start of the replica group this node owns.</summary>
internal static class ReplicaGroupBootstrapRegistration
{
    /// <summary>Registers the service that seeds the group this node owns once every other member can be seeded with it.</summary>
    /// <param name="services">Node component registrations.</param>
    /// <remarks>Registered whenever the replica group registry exists, with or without automatic failover.</remarks>
    internal static void Add(NodeServices services) =>
        _ = services.RunService(static sp => new ReplicaGroupBootstrapService(
            Create(sp),
            (
                sp.Require<ReplicaGroupRegistry>().PeerContact,
                sp.Require<INodeLifetime>(),
                sp.Require<ReplicaGroupCommitters>(),
                sp.Require<ReplicaGroupRegistry>().ApplySignalFor(sp.Require<TopologyOptions>().NodeId)),
            sp.Require<IServerLoggerFactory>().CreateLogger<ReplicaGroupBootstrapService>(),
            sp.Require<TimeProvider>()));

    /// <summary>Creates the first start of the group this node owns.</summary>
    /// <param name="sp">The service provider.</param>
    /// <returns>The first start.</returns>
    /// <exception cref="InvalidOperationException">This node serves no log of the group it owns.</exception>
    private static ReplicaGroupBootstrap Create(IServiceProvider sp)
    {
        var topology = sp.Require<TopologyOptions>();
        var locator = sp.Require<IReplicaGroupLocator>();
        if (!sp.Require<ReplicaGroupRegistry>().TryGetLog(topology.NodeId, out var log))
            throw new InvalidOperationException($"This node does not serve the replica group '{topology.NodeId}' it owns.");

        var members = new string[locator.ReplicaCount];
        locator.GetReplicaGroup(topology.NodeId, members);
        byte[] fingerprint = [.. TopologyFingerprint.CreateFromTopology(topology, sp.Require<MtlsOptions>()).Bytes];
        var header = new ReplicaRpcHeader(
            topology.NodeId,
            fingerprint,
            topology.ConfigurationGeneration,
            0,
            string.Empty,
            topology.NodeId);
        return new ReplicaGroupBootstrap(log, sp.Require<IReplicaBootstrapGateway>(), members, in header, ReplicaVerificationProbe.ProbeTimeout);
    }
}
