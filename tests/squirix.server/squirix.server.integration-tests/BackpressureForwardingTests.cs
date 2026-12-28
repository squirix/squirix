using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime;
using Squirix.Server.Node.Backpressure;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.IntegrationTests;

/// <summary>Per-client backpressure limits follow the calling principal, not the node-to-node connection that forwards its requests.</summary>
public sealed class BackpressureForwardingTests : NodeIntegrationTestBase
{
    private const int Burst = 4;
    private const int MaxCalls = 20;

    /// <summary>The most times the read that must be served is sent while its forward times out.</summary>
    private const int MaxSends = 5;

    /// <summary>
    /// A forwarded request that finds every per-owner forwarding permit of the entry node taken is refused at once as
    /// `peer_busy`, and is served again once the permit is free.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ForwardedRequestFailsFastOnBusyPeer(CancellationToken cancellationToken)
    {
        var options = new IntegrationStartOptions
        {
            BackpressureOptions = new AdmissionOptions
            {
                MaxInFlight = 2,
                MaxQueue = 4,
                SlowdownThreshold = 2,
                MaxSlowdownDelay = TimeSpan.Zero,
                MaxQueueWait = TimeSpan.FromMinutes(1),
            },
            TimeProvider = new FakeTimeProvider(),
        };
        await using var cluster = await StartClusterAsync("node-a", "node-b", options, cancellationToken);
        var key = TestKeyOwnerHelper.TwoNode.FindKeyOwnedBy("default", "node-b", "forwarded-busy-peer");
        using var channel = CreateBinaryChannel(cluster["node-a"].Uri);
        var client = new CacheWireClient(channel);
        var request = new GetValueAsyncRequest { CacheName = "default", Key = key };
        var policy = cluster["node-a"].GetRequiredService<IServerClientPool>().PolicyFor("node-b");
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

        var holder = policy.ExecuteAsync(
            (entered, release),
            static async (s, ct) =>
            {
                s.entered.SetResult();
                await s.release.Task.WaitAsync(Timeout.InfiniteTimeSpan, TimeProvider.System, ct);
                return 0;
            },
            cancellationToken).AsTask();
        await entered.Task.WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            client.GetValueAsync(request, cancellationToken: cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        release.SetResult();
        _ = await holder;
        await ServedAsync(client, request, cancellationToken);

        _ = await Assert.That(refused.StatusCode).IsEqualTo(FrameStatus.ResourceExhausted);
        _ = await Assert.That(refused.Message).Contains("peer_busy");
    }

    /// <summary>
    /// A forwarded request that finds the owner without a free slot is refused at once with no queue wait, and the entry
    /// node gives its only slot back, so the same request is served once the owner has a free slot again.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ForwardedRequestFailsFastOnFullOwner(CancellationToken cancellationToken)
    {
        var options = new IntegrationStartOptions
        {
            BackpressureOptions = new AdmissionOptions
            {
                MaxInFlight = 1,
                MaxQueue = 4,
                SlowdownThreshold = 1,
                MaxSlowdownDelay = TimeSpan.Zero,
                MaxQueueWait = TimeSpan.FromMinutes(1),
            },
            TimeProvider = new FakeTimeProvider(),
        };
        await using var cluster = await StartClusterAsync("node-a", "node-b", options, cancellationToken);
        var key = TestKeyOwnerHelper.TwoNode.FindKeyOwnedBy("default", "node-b", "forwarded-saturated");
        using var channel = CreateBinaryChannel(cluster["node-a"].Uri);
        var client = new CacheWireClient(channel);
        var request = new GetValueAsyncRequest { CacheName = "default", Key = key };
        var ownerGate = cluster["node-b"].GetRequiredService<IBackpressureGate>();

        var (held, heldLease) = await ownerGate.AcquireAsync("grpc", "get", "grpc:holder", cancellationToken);
        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(
            client.GetValueAsync(request, cancellationToken: cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        heldLease.Dispose();
        _ = await client.GetValueAsync(request, cancellationToken: cancellationToken).WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

        _ = await Assert.That(held.IsAccepted).IsTrue();
        _ = await Assert.That(refused.StatusCode).IsEqualTo(FrameStatus.ResourceExhausted);
        _ = await Assert.That(refused.Message).Contains("forwarded_no_slot");
    }

    /// <summary>
    /// Principals with a per-client rate limit are refused independently on the entry node, and the owner does not
    /// pool the forwarded requests of all principals into one bucket of the forwarding connection.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ForwardedRequestsKeepPrincipalIsolation(CancellationToken cancellationToken)
    {
        var credentials = TestJwtHelper.CreateRandomCredentials("https://integration.squirix.test", "grpc-cache");
        var backpressure = new SquirixServerBackpressureOptions { PerClientRateLimitPerSecond = 1, PerClientRateLimitBurst = Burst };
        var options = new IntegrationStartOptions
        {
            BackpressureOptions = backpressure.ToAdmissionOptions(),
            Security = TestNodeSecurityOptions.FromJwtCredentials(credentials),
            TimeProvider = new FakeTimeProvider(),
        };
        await using var cluster = await StartClusterAsync("node-a", "node-b", options, cancellationToken);
        var key = TestKeyOwnerHelper.TwoNode.FindKeyOwnedBy("default", "node-b", "forwarded-backpressure");
        using var channelA = CreateBinaryChannel(cluster["node-a"].Uri, TestJwtHelper.CreateBearerToken(credentials, "tenant-a"));
        using var channelB = CreateBinaryChannel(cluster["node-a"].Uri, TestJwtHelper.CreateBearerToken(credentials, "tenant-b"));
        var clientA = new CacheWireClient(channelA);
        var clientB = new CacheWireClient(channelB);

        var admittedA = await CountAdmittedAsync(clientA, key, cancellationToken);
        var admittedB = await CountAdmittedAsync(clientB, key, cancellationToken);

        _ = await Assert.That(admittedA).IsEqualTo(Burst);
        _ = await Assert.That(admittedB).IsEqualTo(Burst);
    }

    private static async Task<int> CountAdmittedAsync(CacheWireClient client, string key, CancellationToken cancellationToken)
    {
        var admitted = 0;
        while (admitted < MaxCalls)
        {
            try
            {
                _ = await client.GetValueAsync(new GetValueAsyncRequest { CacheName = "default", Key = key }, cancellationToken: cancellationToken);
                admitted++;
            }
            catch (ServerCallException ex) when (ex.StatusCode == FrameStatus.ResourceExhausted)
            {
                break;
            }
        }

        return admitted;
    }

    private static async Task ReadAsync(CacheWireClient client, GetValueAsyncRequest request, CancellationToken cancellationToken) => _ =
        await client.GetValueAsync(request, cancellationToken: cancellationToken).WaitAsync(TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

    /// <summary>Sends a read through the entry node until its forward does not time out.</summary>
    /// <param name="client">The client of the entry node.</param>
    /// <param name="request">The read.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation that fails with the last refusal when the read is not served.</returns>
    /// <remarks>
    /// The read is the first forward to the owner, so it opens the connection; on a loaded host that TLS handshake can outlast the per-attempt
    /// timeout of the forward, which ends the read as a timeout. A read is safe to send again.
    /// </remarks>
    private static async Task ServedAsync(CacheWireClient client, GetValueAsyncRequest request, CancellationToken cancellationToken)
    {
        for (var sends = 1; sends < MaxSends; sends++)
        {
            if (await TryReadAsync(client, request, cancellationToken))
                return;
        }

        await ReadAsync(client, request, cancellationToken);
    }

    /// <summary>Sends the read once and reports whether it was served; a timeout is reported as not served, any other failure is thrown.</summary>
    /// <param name="client">The client of the entry node.</param>
    /// <param name="request">The read.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns><see langword="true" /> when the read was served; <see langword="false" /> when its forward timed out.</returns>
    private static async Task<bool> TryReadAsync(CacheWireClient client, GetValueAsyncRequest request, CancellationToken cancellationToken)
    {
        try
        {
            await ReadAsync(client, request, cancellationToken);
            return true;
        }
        catch (ServerCallException exception) when (exception.StatusCode == FrameStatus.DeadlineExceeded)
        {
            return false;
        }
    }
}
