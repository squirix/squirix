using System;
using System.Globalization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Attributes;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Hosting;

/// <summary>Checks the per-process topology read budget during cold recovery.</summary>
[Immutable]
public sealed class DynamicTopologyProbeTests
{
    private static readonly TimeSpan Bound = TimeSpan.FromSeconds(50);
    private static readonly Uri Endpoint = new("https://localhost:7100");

    /// <summary>A single misplaced hash in the remainder allocation still requires movement.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task BalancedMapMustMatchPlannedCounts(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var view = Balanced(6);
        var cut = view.Ranges[3].End;
        var wrong = Boundary((RangeBoundaryCodec.EndOfSpace / 6U * 4U) + 3U);
        view.Ranges[3].End = wrong;
        view.Ranges[4].Start = wrong;
        var waiting = DynamicTopologyProbe.Balance.WaitAsync((Endpoint, 5, 17), Bound, clock, (_, _, _) => Task.FromResult<ClusterTopologyResponse?>(view), token);
        _ = await Assert.That(waiting.IsCompleted).IsFalse();
        view.Ranges[3].End = cut;
        view.Ranges[4].Start = cut;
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
        return;

        Task<ClusterTopologyResponse?> ReadAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var current = Balanced();
            if (++attempts > 1)
                current.Revision = 18;

            return Task.FromResult<ClusterTopologyResponse?>(current);
        }
    }

    /// <summary>A split raises both epochs but only ownership changes count as movement.</summary>
    [Test]
    public async Task CountsChangesAcrossUnequalBoundaries()
    {
        var view = Balanced();
        var end = RangeBoundaryCodec.EndOfSpace;
        var initial = new DynamicTopologyProbe.InitialMap(
            view.ClusterId,
            10,
            [
                new DynamicTopologyProbe.Interval(0, end / 3U, Id(1), Id(51), 1),
                new DynamicTopologyProbe.Interval(end / 3U, end, Id(3), Id(52), 1),
            ]);

        // Unchanged intersections are [0, 1/4) and [1/2, 3/4).
        var moved = DynamicTopologyProbe.MovedHashes(initial, view, false);
        _ = await Assert.That(moved).IsEqualTo(end / 2U);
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
        _ = await Assert.That(error.Message).Contains("leader of " + Id(4), StringComparison.Ordinal);
    }

    /// <summary>Cancellation requested by the caller stays cancellation.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task PreservesCallerCancellation(CancellationToken token)
    {
        using var parent = CancellationTokenSource.CreateLinkedTokenSource(token);
        var waiting = DynamicTopologyProbe.Balance.WaitAsync(
            (Endpoint, 3, 0),
            Bound,
            new FakeTimeProvider(),
            static (_, _, _) => Task.FromResult<ClusterTopologyResponse?>(null),
            parent.Token);
        await parent.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(waiting, TimeSpan.FromSeconds(5), TimeProvider.System, token);
    }

    /// <summary>Transport failure must not be reported as a successful map containing zero groups.</summary>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    public async Task ReportsUnavailableTopology(CancellationToken token)
    {
        var clock = new FakeTimeProvider();
        var waiting = DynamicTopologyProbe.Balance.WaitAsync(
            (Endpoint, 3, 0),
            Bound,
            clock,
            static (_, _, _) => Task.FromException<ClusterTopologyResponse?>(new ServerCallException(FrameStatus.Unavailable, "offline")),
            token);
        clock.Advance(Bound);
        var error = await NodeAsyncAssert.ThrowsAsync<TimeoutException>(waiting, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        _ = await Assert.That(error.Message).Contains("Unavailable", StringComparison.Ordinal);
        _ = await Assert.That(error.Message).Contains("offline", StringComparison.Ordinal);
        _ = await Assert.That(error.Message).Contains("no topology received", StringComparison.Ordinal);
    }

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
        return;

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

    private static ClusterTopologyResponse Balanced(int groupCount = 4)
    {
        var view = new ClusterTopologyResponse { Version = 2, ClusterId = Id(101), Revision = 17, MapRevision = 12 };
        var count = uint.CreateChecked(groupCount);
        var share = RangeBoundaryCodec.EndOfSpace / count;
        var extra = int.CreateChecked(RangeBoundaryCodec.EndOfSpace % count);
        UInt128 first = 0;
        for (var i = 0; i < groupCount; i++)
        {
            var node = "n" + (i + 1).ToString(CultureInfo.InvariantCulture);
            view.Nodes.Add(new ClusterTopologyNode { NodeId = node, NativeAddress = Endpoint.AbsoluteUri });
            var group = new ClusterTopologyGroup { GroupId = Id(i + 1), Configuration = 1, LeaderNodeId = node, LeaderTerm = 3 };
            for (var j = 0; j < groupCount - 1; j++)
                group.Voters.Add(new ClusterTopologyVoter { NodeId = "n" + (((i + j) % groupCount) + 1).ToString(CultureInfo.InvariantCulture) });

            var end = first + share + (i < extra ? 1U : 0U);

            view.Groups.Add(group);
            view.Ranges.Add(
                new ClusterTopologyRange
                {
                    GroupId = group.GroupId,
                    RangeId = Id(i + 11),
                    Start = Boundary(first),
                    End = Boundary(end),
                    Epoch = i == groupCount - 1 ? 2UL : 1UL,
                });
            first = end;
        }

        return view;
    }

    private static byte[] Boundary(UInt128 value)
    {
        var final = value == RangeBoundaryCodec.EndOfSpace;
        var result = new byte[final ? RangeBoundaryCodec.EndSize : RangeBoundaryCodec.FiniteSize];
        return RangeBoundaryCodec.TryWrite(result, value, final, out var length) && length == result.Length
            ? result
            : throw new InvalidOperationException("Invalid test boundary.");
    }

    private static string Id(int value) => new Guid(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0).ToString("N");
}
