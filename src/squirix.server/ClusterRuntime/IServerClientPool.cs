using System;
using System.Threading;
using Squirix.Networking.Scurry;

namespace Squirix.Server.ClusterRuntime;

/// <summary>Small pool for squirix peer clients keyed by NodeId.</summary>
internal interface IServerClientPool : IAsyncDisposable
{
    /// <summary>Gets the number of registered peers, including the local node, regardless of open connections.</summary>
    int PeerCount { get; }

    IPeerClient ForNode(string nodeId);

    /// <summary>Leases the pooled peer channel of one peer for a single call that bypasses the peer's call policy.</summary>
    /// <param name="nodeId">Target peer node identifier.</param>
    /// <param name="cancellationToken">The caller's token; the lease links it with the pool's disposal.</param>
    /// <returns>The lease; dispose it once the call completed.</returns>
    /// <exception cref="ServerCallException">Thrown with <see cref="FrameStatus.Unavailable" /> when the peer channel has not been registered.</exception>
    /// <exception cref="ObjectDisposedException">Thrown when the pool started to dispose.</exception>
    ServerChannelLease LeaseChannel(string nodeId, CancellationToken cancellationToken);

    IServerCallPolicy PolicyFor(string nodeId);
}
