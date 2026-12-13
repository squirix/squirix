using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks the per-process topology read budget during cold recovery.</summary>
[Immutable]
public sealed class DynamicTopologyProbeTests
{
    private static readonly Uri Endpoint = new("https://localhost:7100");
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(50);

    /// <summary>A stalled call leaves time for a fresh read of the same process.</summary>
    /// <param name="token">The test cancellation token.</param>
    /// <exception cref="InvalidOperationException">A retry changed the endpoint or reused a deadline.</exception>
    [Test]
    public async Task RetriesAfterBoundedRead(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var attempts = 0;
        var waiting = DynamicTopologyProbe.Balance.WaitAsync((Endpoint, 3, 0), Bound, clock, ReadAsync, token);
        clock.Advance(TimeSpan.FromSeconds(1));
        var view = await waiting.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(attempts).IsEqualTo(2);
        _ = await Assert.That(view.Revision).IsEqualTo(17UL);

        Task<ClusterTopologyResponse?> ReadAsync(Uri endpoint, DateTime end, CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (endpoint != Endpoint || end != clock.GetUtcNow().UtcDateTime.AddSeconds(8))
                throw new InvalidOperationException("The read must have a fresh deadline and stay on the same process.");

            attempts++;
            if (attempts == 1)
            {
                clock.Advance(TimeSpan.FromSeconds(8));
                return Task.FromException<ClusterTopologyResponse?>(new ServerCallException(FrameStatus.DeadlineExceeded, "status deadline"));
            }

            return Task.FromResult<ClusterTopologyResponse?>(Balanced());
        }
    }

    /// <summary>A balanced but older map cannot satisfy the applied revision requirement.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task BalancedMapMustReachMinimumRevision(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var attempts = 0;
        var waiting = DynamicTopologyProbe.Balance.WaitAsync((Endpoint, 3, 18), Bound, clock, (_, _, ct) => ReadAsync(ct), token);
        _ = await Assert.That(waiting.IsCompleted).IsFalse();
        clock.Advance(TimeSpan.FromSeconds(1));

        var view = await waiting.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(attempts).IsEqualTo(2);
        _ = await Assert.That(view.Revision).IsEqualTo(18UL);

        Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var current = Balanced();
            if (++attempts > 1)
                current.Revision = 18;

            return Task.FromResult<ClusterTopologyResponse?>(current);
        }
    }

    /// <summary>Transport failure must not be reported as a successful map containing zero groups.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ReportsUnavailableTopology(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var waiting = DynamicTopologyProbe.Balance.WaitAsync(
            (Endpoint, 3, 0), Bound, clock, static (_, _, _) => Task.FromException<ClusterTopologyResponse?>(new ServerCallException(FrameStatus.Unavailable, "offline")), token);
        clock.Advance(Bound);
        var error = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(waiting, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(error.Message).Contains("Unavailable", StringComparison.Ordinal);
        _ = await Assert.That(error.Message).Contains("no topology received", StringComparison.Ordinal);
    }

    /// <summary>A complete map without a serving leader still fails at the original deadline.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task MissingLeaderFailsAtOriginalBound(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var view = Balanced();
        view.Groups[3].LeaderTerm = 0;
        var waiting = DynamicTopologyProbe.Balance.WaitAsync((Endpoint, 3, 0), Bound, clock, (_, _, _) => Task.FromResult<ClusterTopologyResponse?>(view), token);
        clock.Advance(Bound);
        var error = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(waiting, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(error.Message).Contains("revision 17", StringComparison.Ordinal);
        _ = await Assert.That(error.Message).Contains("leader of g4", StringComparison.Ordinal);
    }

    /// <summary>Cancellation requested by the caller stays cancellation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task PreservesCallerCancellation(CancellationToken token)
    {
        using var parent = CancellationTokenSource.CreateLinkedTokenSource(token);
        var waiting = DynamicTopologyProbe.Balance.WaitAsync(
            (Endpoint, 3, 0), Bound, new FakeTimeProvider(), static (_, _, _) => Task.FromResult<ClusterTopologyResponse?>(null), parent.Token);
        await parent.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(waiting, TimeSpan.FromSeconds(5), TimeProvider.System, token);
    }

    private static ClusterTopologyResponse Balanced()
    {
        var view = new ClusterTopologyResponse { Revision = 17 };
        string[] groups = ["g1", "g2", "g3", "g4"];
        string[] nodes = ["n1", "n2", "n3", "n4"];
        for (var i = 0; i < groups.Length; i++)
        {
            view.Nodes.Add(new ClusterTopologyNode { NodeId = nodes[i], NativeAddress = Endpoint.AbsoluteUri });
            var group = new ClusterTopologyGroup { GroupId = groups[i], LeaderNodeId = nodes[i], LeaderTerm = 3 };
            for (var j = 0; j < 3; j++)
                group.Voters.Add(new ClusterTopologyVoter { NodeId = nodes[(i + j) % nodes.Length] });

            view.Groups.Add(group);
            view.Ranges.Add(new ClusterTopologyRange
            {
                GroupId = groups[i],
                FirstSlot = uint.CreateChecked(i * 4096),
                EndSlot = uint.CreateChecked((i + 1) * 4096),
                Epoch = i == 3 ? 2UL : 1UL,
            });
        }

        return view;
    }
}
