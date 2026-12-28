extern alias Sdk;

using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Sdk::Squirix;
using Sdk::Squirix.Transport;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ClusterHosting.Fixtures;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ChaosTests.Cache.MultiNode.Failover;

/// <summary>
/// With two of three replicas gone no majority exists: a write through the surviving node, whether it led the group or followed it, ends
/// with a failure the client can retry within the operation deadline of the SDK, and is never acknowledged.
/// </summary>
[Explicit]
[Property("Suite", "ClientChaos")]
public sealed class NoQuorumFailoverTests
{
    private const string CacheName = "no-quorum";

    /// <summary>The group under test, named after its owner; the test finds its leader at run time.</summary>
    private const string Group = "nodeA";

    /// <summary>The per-attempt timeout of the SDK, which the SDK applies as a cancellation token and the server never sees; mirrors the internal per-attempt timeout of the SDK.</summary>
    private static readonly TimeSpan AttemptTimeout = TimeSpan.FromSeconds(3);

    /// <summary>How far past the operation deadline a failure may arrive on a loaded agent.</summary>
    private static readonly TimeSpan Margin = TimeSpan.FromSeconds(10);

    /// <summary>The operation deadline of the SDK: five per-attempt timeouts of three seconds, shared by every attempt of one call.</summary>
    private static readonly TimeSpan OperationDeadline = TimeSpan.FromSeconds(15);

    /// <summary>
    /// The surviving node followed the group, so no leader exists to commit the write. Once the node knows no leader, a read through it is
    /// refused as unavailable by the node itself, within one per-attempt timeout of the SDK, so the SDK reports the refusal and not a timeout.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that represents the asynchronous test.</returns>
    [Test]
    [Timeout(120_000)]
    public Task SurvivingFollowerFailsWrites(CancellationToken cancellationToken) => WriteFailsAsync(nameof(SurvivingFollowerFailsWrites), false, cancellationToken);

    /// <summary>The surviving node led the group, so it alone appends the write and never gets a majority for it.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that represents the asynchronous test.</returns>
    [Test]
    [Timeout(120_000)]
    public Task SurvivingLeaderFailsWrites(CancellationToken cancellationToken) => WriteFailsAsync(nameof(SurvivingLeaderFailsWrites), true, cancellationToken);

    /// <summary>
    /// Waits until the surviving follower knows no leader, then reads once through the wire the way the SDK does: with the operation deadline,
    /// and a token that ends the attempt after one per-attempt timeout. The node must refuse as unavailable by itself before the token fires,
    /// which would end the call as cancelled.
    /// </summary>
    /// <param name="cluster">The cluster.</param>
    /// <param name="probe">The leader probe of the cluster.</param>
    /// <param name="survivor">The surviving follower.</param>
    /// <param name="key">A key of the group.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that represents the asynchronous check.</returns>
    private static async Task AssertRefusesReadInOneAttemptAsync(
        HostedCluster cluster,
        ClusterLeaderProbe<ClusterStartOptions> probe,
        string survivor,
        string key,
        CancellationToken cancellationToken)
    {
        await probe.WaitForNoKnownLeaderAsync(survivor, Group, FailoverSteps.Bound, cancellationToken);
        await using var wire = WireClient.Connect(cluster.GetUri(survivor));
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        attempt.CancelAfter(AttemptTimeout);
        var refusal = await NodeAsyncAssert.ThrowsAsync<WireCallException>(
            wire.ReadAsync(CacheName, key, OperationDeadline, attempt.Token),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That((refusal.StatusCode, refusal.Message)).IsEqualTo((WireStatus.Unavailable, WireClient.NoLeaderRefusalDetail))
                        .Because($"a node without a leader must refuse the read as unavailable within one attempt, got {Describe(refusal)}");
    }

    private static string Describe(Exception exception) =>
        exception is WireCallException rpc ? $"{nameof(WireCallException)} {rpc.StatusCode} '{rpc.Message}'" : exception.GetType().Name;

    /// <summary>Determines whether a failure is one the client may answer by sending the write again: an unavailable or timed out call, or an unknown commit.</summary>
    /// <param name="exception">The failure.</param>
    /// <returns><see langword="true" /> for a retryable failure; otherwise <see langword="false" />.</returns>
    private static bool IsRetryable(Exception exception) => exception is CommitOutcomeUnknownException or SquirixTransportException
    {
        StatusCode: CacheTransportStatusCode.Unavailable or CacheTransportStatusCode.DeadlineExceeded,
    };

    /// <summary>Stops the two other members, then writes through the survivor and measures how it fails.</summary>
    /// <param name="testName">The test name, which names the data directory and seeds the election jitter.</param>
    /// <param name="leaderSurvives">Whether the survivor is the leader of the group, or a follower.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>A task that represents the asynchronous test.</returns>
    private static async Task WriteFailsAsync(string testName, bool leaderSurvives, CancellationToken cancellationToken)
    {
        await using var cluster = await HostedCluster.StartThreeNodeAsync(testName, FailoverSteps.Options(testName), true, cancellationToken);
        var probe = new ClusterLeaderProbe<ClusterStartOptions>(cluster.Cluster);
        var (leader, _) = await probe.WaitForStableLeaderAsync(Group, FailoverSteps.ThreeNodes, FailoverSteps.Bound, cancellationToken);
        var survivor = leaderSurvives ? leader : FailoverSteps.Except(FailoverSteps.ThreeNodes, leader)[0];
        var key = FailoverSteps.KeysOf(CacheName, Group, "quorum", 1)[0];
        var cache = await cluster.GetCacheAsync<long>(CacheName, survivor, cancellationToken);
        await cache.SetAsync(key, 1L, cancellationToken: cancellationToken);

        foreach (var member in FailoverSteps.Except(FailoverSteps.ThreeNodes, survivor))
            await cluster.StopNodeAsync(member);

        // The token only guards against a hang: a call that outlasts it fails the test with a cancellation, not with a late failure.
        using var guard = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        guard.CancelAfter(FailoverSteps.Bound);
        var started = Stopwatch.GetTimestamp();
        var failure = await NodeAsyncAssert.ThrowsOneOfAsync<CommitOutcomeUnknownException, SquirixTransportException>(
            cache.SetAsync(key, 2L, cancellationToken: guard.Token),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        var elapsed = Stopwatch.GetElapsedTime(started);

        if (!leaderSurvives)
            await AssertRefusesReadInOneAttemptAsync(cluster, probe, survivor, key, cancellationToken);

        _ = await Assert.That(leaderSurvives || failure is SquirixTransportException { StatusCode: CacheTransportStatusCode.Unavailable }).IsTrue()
                        .Because($"a follower without a leader must refuse the write as unavailable, got {Describe(failure)}");
        _ = await Assert.That(IsRetryable(failure)).IsTrue().Because($"a write without a quorum must fail retryably, got {Describe(failure)}");
        _ = await Assert.That(elapsed).IsLessThanOrEqualTo(OperationDeadline + Margin).Because($"the write ended after {elapsed.TotalSeconds:F1} s with {Describe(failure)}");
    }
}
