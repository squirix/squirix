using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Attributes;
using Squirix.E2ETests.Fixtures;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Mtls;
using Squirix.Testing.ClusterHosting.Fixtures;
using Squirix.Transport;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests.Cache.MultiNode;

/// <summary>End-to-end coverage for internode mTLS cluster forwarding and failure modes.</summary>
[Immutable]
public sealed class InterNodeMtlsTests
{
    /// <summary>Verifies a two-node cluster with internode mTLS enabled starts and serves SDK traffic.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ClusterWithInterNodeMtlsStartsUp(CancellationToken cancellationToken)
    {
        await using var host = await HostedCluster.StartTwoNodeAsync(cancellationToken: cancellationToken);
        var cluster = await ConnectTwoNodeCachesAsync(host, cancellationToken);

        await cluster.CacheA.SetAsync("mtls-startup", "ok", cancellationToken: cancellationToken);

        _ = await Assert.That((await cluster.CacheB.GetValueAsync("mtls-startup", cancellationToken)).Value).IsEqualTo("ok");
    }

    /// <summary>Verifies node B rejects internode forwarding when node A presents a certificate signed by an untrusted CA.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ForwardFailsUntrustedCallerCert(CancellationToken cancellationToken)
    {
        await using var cluster = await HostedCluster.StartTwoNodeAsync(
            new MultiNodeStartOptions { NodeAProfile = TestNodeProfile.UntrustedOutboundClientCertificate },
            cancellationToken: cancellationToken);
        var cache = await ConnectForForwardingAsync(cluster, cancellationToken);
        var key = KeyOwnerHelper.TwoNode.FindKeyOwnedBy("orders", "nodeB", "e2e-untrusted-client");

        await AssertForwardRejectedOrUnknownAsync(cache.SetAsync(key, "blocked", cancellationToken: cancellationToken), cancellationToken);
        var owner = await cluster.GetCacheAsync<object?>("orders", "nodeB", cancellationToken);
        _ = await Assert.That((await owner.GetValueAsync(key, cancellationToken)).Found).IsFalse();
    }

    /// <summary>Verifies node A rejects internode forwarding to node C with an untrusted server certificate while node B traffic still flows.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ForwardFailsUntrustedNodeCCert(CancellationToken cancellationToken)
    {
        var options = new MultiNodeStartOptions { NodeCProfile = TestNodeProfile.UntrustedInboundServerCertificate };
        await using var cluster = await HostedCluster.StartThreeNodeAsync(nameof(ForwardFailsUntrustedNodeCCert), options, cancellationToken: cancellationToken);
        var rejectedKey = KeyOwnerHelper.ThreeNode.FindKeyOwnedBy("orders", "nodeC", "e2e-untrusted-node-c");
        await using var clientA = await cluster.ConnectClientAsync("nodeA", cancellationToken);
        var cacheA = await clientA.GetCacheAsync<object?>("orders", cancellationToken);

        await AssertForwardRejectedOrUnknownAsync(cacheA.SetAsync(rejectedKey, "blocked", cancellationToken: cancellationToken), cancellationToken);
        var rejectedOwner = await cluster.GetCacheAsync<object?>("orders", "nodeC", cancellationToken);
        _ = await Assert.That((await rejectedOwner.GetValueAsync(rejectedKey, cancellationToken)).Found).IsFalse();

        // Only node C is distrusted: traffic to healthy node B keeps flowing through node A.
        var healthyKey = KeyOwnerHelper.ThreeNode.FindKeyOwnedBy("orders", "nodeB", "e2e-trusted-node-b");
        await cacheA.SetAsync(healthyKey, "ok", cancellationToken: cancellationToken);
        _ = await Assert.That((await cacheA.GetValueAsync(healthyKey, cancellationToken)).Value).IsEqualTo("ok");
    }

    /// <summary>Verifies node A rejects internode forwarding when node B presents an untrusted server certificate.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ForwardFailsUntrustedOwnerCert(CancellationToken cancellationToken)
    {
        await using var cluster = await HostedCluster.StartTwoNodeAsync(
            new MultiNodeStartOptions { NodeBProfile = TestNodeProfile.UntrustedInboundServerCertificate },
            cancellationToken: cancellationToken);
        var cache = await ConnectForForwardingAsync(cluster, cancellationToken);
        var key = KeyOwnerHelper.TwoNode.FindKeyOwnedBy("orders", "nodeB", "e2e-untrusted-server");

        await AssertForwardRejectedOrUnknownAsync(cache.SetAsync(key, "blocked", cancellationToken: cancellationToken), cancellationToken);
        var rejectedOwner = await cluster.GetCacheAsync<object?>("orders", "nodeB", cancellationToken);
        _ = await Assert.That((await rejectedOwner.GetValueAsync(key, cancellationToken)).Found).IsFalse();
    }

    /// <summary>Verifies expired peer certificates are rejected for internode forwarding.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ForwardFailsWhenPeerCertificateIsExpired(CancellationToken cancellationToken)
    {
        await using var cluster = await HostedCluster.StartTwoNodeAsync(
            new MultiNodeStartOptions { NodeAProfile = TestNodeProfile.ExpiredPeerCertificate },
            cancellationToken: cancellationToken);
        var cache = await ConnectForForwardingAsync(cluster, cancellationToken);
        var key = KeyOwnerHelper.TwoNode.FindKeyOwnedBy("orders", "nodeB", "e2e-expired-peer");

        await AssertForwardRejectedOrUnknownAsync(cache.SetAsync(key, "blocked", cancellationToken: cancellationToken), cancellationToken);
        var owner = await cluster.GetCacheAsync<object?>("orders", "nodeB", cancellationToken);
        _ = await Assert.That((await owner.GetValueAsync(key, cancellationToken)).Found).IsFalse();
    }

    /// <summary>Verifies node B rejects internode forwarding when node A does not present a client certificate.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ForwardFailsWithoutCallerCertificate(CancellationToken cancellationToken)
    {
        await using var cluster = await HostedCluster.StartTwoNodeAsync(
            new MultiNodeStartOptions { NodeAProfile = TestNodeProfile.NoOutboundClientCertificate },
            cancellationToken: cancellationToken);
        var cache = await ConnectForForwardingAsync(cluster, cancellationToken);
        var key = KeyOwnerHelper.TwoNode.FindKeyOwnedBy("orders", "nodeB", "e2e-no-client-cert");

        await AssertForwardRejectedOrUnknownAsync(cache.SetAsync(key, "blocked", cancellationToken: cancellationToken), cancellationToken);
        var owner = await cluster.GetCacheAsync<object?>("orders", "nodeB", cancellationToken);
        _ = await Assert.That((await owner.GetValueAsync(key, cancellationToken)).Found).IsFalse();
    }

    /// <summary>Verifies external JWT authentication works independently of internode mTLS forwarding.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task JwtAuthIndependentOfInterNodeMtls(CancellationToken cancellationToken)
    {
        var credentials = JwtHelper.CreateSymmetricCredentials();
        var security = TestNodeSecurityOptions.FromJwtCredentials(credentials);

        await using var cluster = await HostedCluster.StartTwoNodeAsync(new MultiNodeStartOptions { Security = security }, cancellationToken: cancellationToken);
        var key = KeyOwnerHelper.TwoNode.FindKeyOwnedBy("orders", "nodeB", "e2e-jwt-mtls");
        var provider = CreateBearerTokenProvider(TestJwtHelper.CreateBearerToken(credentials));
        var nodeA = cluster.GetUri("nodeA");
        var nodeB = cluster.GetUri("nodeB");
        await using var clientA = await LoopbackConnect.ConnectAsync(nodeA, provider, cancellationToken);
        await using var clientB = await LoopbackConnect.ConnectAsync(nodeB, provider, cancellationToken);
        var cacheA = await clientA.GetCacheAsync<object?>("orders", cancellationToken);
        var cacheB = await clientB.GetCacheAsync<object?>("orders", cancellationToken);

        await cacheA.SetAsync(key, "jwt-forwarded", cancellationToken: cancellationToken);

        _ = await Assert.That((await cacheB.GetValueAsync(key, cancellationToken)).Value).IsEqualTo("jwt-forwarded");
    }

    /// <summary>Verifies a client connected to node A forwards owner mutations to node B overtrusted internode mTLS.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task NodeAClientForwardsToOwnerOverMtls(CancellationToken cancellationToken)
    {
        await using var host = await HostedCluster.StartTwoNodeAsync(cancellationToken: cancellationToken);
        var cluster = await ConnectTwoNodeCachesAsync(host, cancellationToken);
        var key = KeyOwnerHelper.TwoNode.FindKeyOwnedBy("orders", "nodeB", "e2e-mtls-forward");
        await cluster.CacheA.SetAsync(key, "forwarded", cancellationToken: cancellationToken);

        _ = await Assert.That((await cluster.CacheB.GetValueAsync(key, cancellationToken)).Value).IsEqualTo("forwarded");
    }

    /// <summary>Verifies an public listener does not serve peer reads.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PublicListenerRejectsPeerReads(CancellationToken cancellationToken)
    {
        var credentials = JwtHelper.CreateSymmetricCredentials();
        var security = TestNodeSecurityOptions.FromJwtCredentials(credentials);

        await using var cluster = await HostedCluster.StartTwoNodeAsync(new MultiNodeStartOptions { Security = security }, cancellationToken: cancellationToken);
        var negotiated = await InterNodeProbe.NegotiatesPeerProtocolAsync(cluster.GetUri("nodeB"), cancellationToken);
        _ = await Assert.That(negotiated).IsFalse();
    }

    private static async Task AssertForwardRejectedAsync(SquirixTransportException exception)
    {
        _ = await Assert.That(
            exception.StatusCode == CacheTransportStatusCode.Unavailable || exception.StatusCode == CacheTransportStatusCode.Internal ||
            exception.StatusCode == CacheTransportStatusCode.Unknown || exception.StatusCode == CacheTransportStatusCode.DeadlineExceeded).IsTrue();
    }

    private static async Task AssertForwardRejectedOrUnknownAsync(Task write, CancellationToken cancellationToken)
    {
        var failed = false;
        try
        {
            await write.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        }
        catch (SquirixTransportException error)
        {
            await AssertForwardRejectedAsync(error);
            failed = true;
        }
        catch (CommitOutcomeUnknownException)
        {
            failed = true;
        }

        _ = await Assert.That(failed).IsTrue();
    }

    private static async Task<ICache<object?>> ConnectForForwardingAsync(HostedCluster cluster, CancellationToken cancellationToken)
    {
        var clientA = await cluster.ConnectClientAsync("nodeA", cancellationToken);

        // Keep the SDK warmup on B so an unreachable peer cannot masquerade as certificate rejection.
        _ = await cluster.ConnectClientAsync("nodeB", cancellationToken);
        return await clientA.GetCacheAsync<object?>("orders", cancellationToken);
    }

    private static async Task<TwoNodeNamedCaches<object?>> ConnectTwoNodeCachesAsync(HostedCluster cluster, CancellationToken cancellationToken)
    {
        var clientA = await cluster.ConnectClientAsync("nodeA", cancellationToken);
        var clientB = await cluster.ConnectClientAsync("nodeB", cancellationToken);
        return await TwoNodeNamedCaches<object?>.CreateAsync(cluster, clientA, clientB, cancellationToken);
    }

    private static Func<CancellationToken, ValueTask<string>> CreateBearerTokenProvider(string token) => new FixedBearerTokenProvider(token).ProvideAsync;
}
