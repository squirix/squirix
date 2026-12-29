using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests;

/// <summary>Protects the hold-open internal mTLS port discipline that keeps parallel multi-node tests from colliding.</summary>
public sealed class ClusterIdentityInternalPortTests
{
    /// <summary>A disposed identity refuses to build peers instead of reallocating internal ports nothing would release.</summary>
    [Test]
    public async Task BuildPeersThrowsAfterDispose()
    {
        using var primaryA = ListenPortPool.ServerUnitTests.HoldPort();
        using var primaryB = ListenPortPool.ServerUnitTests.HoldPort();
        var identity = new ClusterIdentity();
        identity.Dispose();

        var ex = NodeExceptionAssert.For<ObjectDisposedException>().Throws(
            (Identity: identity, Primaries: new[] { primaryA.HttpUri, primaryB.HttpUri }),
            static state => _ = CreateTwoNodePeers(state.Identity, state.Primaries));

        _ = await Assert.That(ex.ObjectName).Contains(nameof(ClusterIdentity), StringComparison.Ordinal);
    }

    /// <summary>Parallel cluster owners must receive distinct internal ports.</summary>
    [Test]
    public async Task ClustersGetDistinctInternalPorts()
    {
        const int ownerCount = 8;
        var seen = new HashSet<int>();
        var identities = new ClusterIdentity[ownerCount];
        try
        {
            for (var i = 0; i < ownerCount; i++)
            {
                identities[i] = new ClusterIdentity();
                using var primaryA = ListenPortPool.ServerUnitTests.HoldPort();
                using var primaryB = ListenPortPool.ServerUnitTests.HoldPort();
                var peers = CreateTwoNodePeers(identities[i], [primaryA.HttpUri, primaryB.HttpUri]);
                for (var p = 0; p < peers.Length; p++)
                {
                    var internalPort = GetInterNodePort(peers[p]);
                    _ = await Assert.That(seen.Add(internalPort)).IsTrue().Because($"Internal port {internalPort} was issued twice.");
                }
            }
        }
        finally
        {
            for (var i = 0; i < ownerCount; i++)
                identities[i].Dispose();
        }
    }

    /// <summary>An allocated internal port must stay bound until released, so a parallel test cannot grab it between probing and the native bind.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task InternalPortStaysBoundUntilReleased(CancellationToken cancellationToken)
    {
        using var identity = new ClusterIdentity();
        using var primaryA = ListenPortPool.ServerUnitTests.HoldPort();
        using var primaryB = ListenPortPool.ServerUnitTests.HoldPort();
        var peers = CreateTwoNodePeers(identity, [primaryA.HttpUri, primaryB.HttpUri]);
        var internalPort = GetInterNodePort(peers[0]);

        _ = NodeExceptionAssert.For<SocketException>().Throws(internalPort, static port => BindExclusively(port));

        identity.Dispose();
        await BindExclusivelyEventuallyAsync(internalPort, cancellationToken);

        _ = await Assert.That(GetInterNodePort(peers[1]) != internalPort).IsTrue().Because("Sibling nodes must not share one internal listener port.");
    }

    /// <summary>A new node id introduced ahead of an already-assigned, released sibling must not reassign the sibling's internal port.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NewNodeDoesNotStealSiblingPort(CancellationToken cancellationToken)
    {
        using var identity = new ClusterIdentity();
        using var primaryA = ListenPortPool.ServerUnitTests.HoldPort();
        using var primaryB = ListenPortPool.ServerUnitTests.HoldPort();
        var primaries = new[] { primaryA.HttpUri, primaryB.HttpUri };
        var peers = CreateTwoNodePeers(identity, primaries);
        var nodeBPort = GetInterNodePort(peers[1]);

        // Release nodeB's internal port for a real bind, matching what a successful start does.
        var nodeBCluster = new TopologyOptions(peers) { NodeId = "nodeB", Uri = primaries[1] };
        _ = await identity.ResolveNodeStartupForBindAsync(nodeBCluster, TestNodeProfile.Normal, cancellationToken).ConfigureAwait(false);

        // A brand-new node id ordered ahead of nodeB in the topology must not exclude nodeB's own
        // already-assigned port from itself and force an unnecessary reallocation.
        using var primaryLegacy = ListenPortPool.ServerUnitTests.HoldPort();
        ClusterNode[] newTopology = [new("nodeLegacy", primaryLegacy.HttpUri), new("nodeB", primaries[1])];
        var identityRef = identity;
        var newPeers = ClusterIdentity.CreatePeers(newTopology, ref identityRef);

        _ = await Assert.That(GetInterNodePort(newPeers[1])).IsEqualTo(nodeBPort).Because("A newly introduced node must not reassign an already-held sibling's internal port.");
    }

    /// <summary>A disposed identity refuses to resolve node startup material instead of recreating the CA bundle and internal ports.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ResolveNodeStartupThrowsAfterDispose(CancellationToken cancellationToken)
    {
        using var primaryA = ListenPortPool.ServerUnitTests.HoldPort();
        using var primaryB = ListenPortPool.ServerUnitTests.HoldPort();
        var identity = new ClusterIdentity();
        var primaries = new[] { primaryA.HttpUri, primaryB.HttpUri };
        var peers = CreateTwoNodePeers(identity, primaries);
        var cluster = new TopologyOptions(peers) { NodeId = "nodeA", Uri = primaries[0] };
        identity.Dispose();

        _ = await NodeAsyncAssert.ThrowsAsync<ObjectDisposedException>(
            identity.ResolveNodeStartupForBindAsync(cluster, TestNodeProfile.Normal, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
    }

    /// <summary>A restart keeps the released internal port; rebuilding peers does not re-hold it, the restarting node's own startup does.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RestartKeepsReleasedInternalPort(CancellationToken cancellationToken)
    {
        using var identity = new ClusterIdentity();
        using var primaryA = ListenPortPool.ServerUnitTests.HoldPort();
        using var primaryB = ListenPortPool.ServerUnitTests.HoldPort();
        var primaries = new[] { primaryA.HttpUri, primaryB.HttpUri };
        var peers = CreateTwoNodePeers(identity, primaries);
        var cluster = new TopologyOptions(peers) { NodeId = "nodeA", Uri = primaries[0] };

        var first = await identity.ResolveNodeStartupForBindAsync(cluster, TestNodeProfile.Normal, cancellationToken).ConfigureAwait(false);
        var firstPort = first.Options!.InternalListenPort;

        // Simulate a failed start / restart with the same identity: rebuilding the peers advertises the
        // same assigned port without re-holding it, because a live peer would already own the bind.
        var peersRetry = CreateTwoNodePeers(identity, primaries);
        var retryPort = GetInterNodePort(peersRetry[0]);
        _ = await Assert.That(retryPort).IsEqualTo(firstPort).Because("Restart must preserve the assigned internal port.");
        BindExclusively(retryPort);

        var retryCluster = new TopologyOptions(peersRetry) { NodeId = "nodeA", Uri = primaries[0] };
        var second = await identity.ResolveNodeStartupForBindAsync(retryCluster, TestNodeProfile.Normal, cancellationToken).ConfigureAwait(false);
        _ = await Assert.That(second.Options!.InternalListenPort).IsEqualTo(firstPort).Because("Retry certificate generation must reuse the preserved internal port.");

        // The retry re-holds the port for certificate generation and releases it for the real bind.
        await BindExclusivelyEventuallyAsync(firstPort, cancellationToken);
    }

    private static void BindExclusively(int port)
    {
        using var listener = new TcpListener(IPAddress.Loopback, port);
        listener.Server.ExclusiveAddressUse = true;
        listener.Server.SetSocketOption(SocketOptionLevel.Socket, SocketOptionName.ReuseAddress, false);
        listener.Start();
        listener.Stop();
    }

    /// <summary>Binds the port once its hold is released, tolerating the short delay some systems (macOS) need to free a closed listener's port.</summary>
    /// <param name="port">The port that must become bindable.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that completes once the port was bound; it fails when the port stays busy for five seconds.</returns>
    private static async Task BindExclusivelyEventuallyAsync(int port, CancellationToken cancellationToken)
    {
        var started = Stopwatch.GetTimestamp();
        while (true)
        {
            try
            {
                BindExclusively(port);
                return;
            }
            catch (SocketException) when (Stopwatch.GetElapsedTime(started) < TimeSpan.FromSeconds(5))
            {
                await Task.Delay(TimeSpan.FromMilliseconds(50), TimeProvider.System, cancellationToken);
            }
        }
    }

    private static ServerPeer[] CreateTwoNodePeers(ClusterIdentity? identity, Uri[] primaries) => ClusterIdentity.CreatePeers(
        [new ClusterNode("nodeA", primaries[0]), new ClusterNode("nodeB", primaries[1])],
        ref identity);

    private static int GetInterNodePort(ServerPeer peer)
    {
        ArgumentNullException.ThrowIfNull(peer);
        var interNodeUri = peer.InterNodeUri;
        return interNodeUri == null ? throw new InvalidOperationException("Expected an internode mTLS URL for a multi-node topology.") : interNodeUri.Port;
    }
}
