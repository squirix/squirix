using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using Squirix.Server.Attributes;

namespace Squirix.Server.ClusterRuntime;

[Immutable]
internal sealed class TopologyOptions
{
    /// <summary>
    /// The default bound of the dial of a client forward, before any TLS handshake: the most the validation allows (half of the leader refusal margin), so a connect failure
    /// lands before the deadline of a forward.
    /// </summary>
    internal static readonly TimeSpan DefaultForwardConnectTimeout = TimeSpan.FromMilliseconds(500);

    private readonly ServerPeer[] _peers;

    [SetsRequiredMembers]
    internal TopologyOptions(IReadOnlyList<ServerPeer> peers)
    {
        // Always snapshot into a private array so later mutation of the caller's collection (including
        // a caller-held ServerPeer[]) cannot change this instance and the [Immutable] guarantee holds.
        _peers = [.. peers];
    }

    [SetsRequiredMembers]
    internal TopologyOptions(ServerPeer peer)
    {
        _peers = [peer];
    }

    /// <summary>Gets a value indicating whether automatic failover may trigger leader election (default false).</summary>
    internal bool AutomaticFailoverEnabled { get; init; }

    internal required string ClusterId { get; init; } = "cluster";

    /// <summary>Gets the configuration generation of the cluster topology (must be greater than zero).</summary>
    internal ulong ConfigurationGeneration { get; init; } = 1;

    /// <summary>Gets the longest time the dial of a client forward to a peer, before any TLS handshake, may take before it fails as a connect failure.</summary>
    internal TimeSpan ForwardConnectTimeout { get; init; } = DefaultForwardConnectTimeout;

    internal required string NodeId { get; init; } = "node";

    /// <summary>Gets the startup endpoints. The catalog tracks membership changes after startup.</summary>
    internal IReadOnlyList<ServerPeer> Peers => _peers;

    /// <summary>Gets a value indicating whether quorum reads require majority confirmation (default false).</summary>
    internal bool QuorumReadsEnabled { get; init; }

    internal int RebalanceConcurrency { get; init; } = 1;

    /// <summary>Gets the configured replica factor including the original owner (default 1).</summary>
    internal int ReplicaCount { get; init; } = 1;

    /// <summary>Gets a value indicating whether the operator explicitly opted into RF&gt;1 replication (default false).</summary>
    internal bool ReplicationEnabled { get; init; }

    internal required Uri Uri { get; init; } = new("tcp://localhost:6001");
}
