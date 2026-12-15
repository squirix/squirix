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

    /// <summary>A one-slot difference in allocation of remainder slots still requires movement.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task BalancedMapMustMatchPlannedCounts(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var view = Balanced(6);
        view.Ranges[3].EndSlot--;
        view.Ranges[4].FirstSlot--;
        var waiting = DynamicTopologyProbe.Balance.WaitAsync(
            (Endpoint, 5, 17), Bound, clock, (_, _, _) => Task.FromResult<ClusterTopologyResponse?>(view), token);
        _ = await Assert.That(waiting.IsCompleted).IsFalse();
        view.Ranges[3].EndSlot++;
        view.Ranges[4].FirstSlot++;
        clock.Advance(TimeSpan.FromSeconds(1));
        var ready = await waiting.WaitAsync(TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(ready.Revision).IsEqualTo(17UL);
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
        _ = await Assert.That(error.Message).Contains("offline", StringComparison.Ordinal);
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

    private static ClusterTopologyResponse Balanced(int groupCount = 4)
    {
        var view = new ClusterTopologyResponse { Revision = 17 };
        var (share, extra) = Math.DivRem(16384, groupCount);
        uint first = 0;
        for (var i = 0; i < groupCount; i++)
        {
            var node = "n" + (i + 1).ToString(System.Globalization.CultureInfo.InvariantCulture);
            view.Nodes.Add(new ClusterTopologyNode { NodeId = node, NativeAddress = Endpoint.AbsoluteUri });
            var group = new ClusterTopologyGroup { GroupId = "g" + (i + 1).ToString(System.Globalization.CultureInfo.InvariantCulture), LeaderNodeId = node, LeaderTerm = 3 };
            for (var j = 0; j < groupCount - 1; j++)
                group.Voters.Add(new ClusterTopologyVoter { NodeId = "n" + (((i + j) % groupCount) + 1).ToString(System.Globalization.CultureInfo.InvariantCulture) });

            var end = first + uint.CreateChecked(share + (i < extra ? 1 : 0));

            view.Groups.Add(group);
            view.Ranges.Add(new ClusterTopologyRange
            {
                GroupId = group.GroupId,
                FirstSlot = first,
                EndSlot = end,
                Epoch = i == groupCount - 1 ? 2UL : 1UL,
            });
            first = end;
        }

        return view;
    }
}
