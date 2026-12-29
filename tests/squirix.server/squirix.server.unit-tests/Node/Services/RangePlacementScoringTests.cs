using System;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.Node.Services.RangePlacementScoring;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks range placement scoring.</summary>
public sealed class RangePlacementScoringTests
{
    private static readonly RangePlacementResources Capacity = new(10_000, 10_000, 10_000, 10_000, 10_000);
    private static readonly Guid Group = new(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1);
    private static readonly RangeCatalogPolicy Policy = new(1, 7, true, false, 4000, 8000, 1);
    private static readonly Guid Range = new(0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 2);

    /// <summary>Checks that leader preference is relative to global optimum not previous candidate.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task LeaderPreferenceUsesGlobalOptimum()
    {
        var best = Move(5500);
        var bridge = Move(5700);
        var leader = Move(5900) with { Action = RangePlacementKind.Leader, Cost = default };
        Candidate[] actions = [leader, bridge, best];
        for (var i = 0; i < 3; i++)
        {
            _ = await Assert.That(actions[Choose(in Policy, actions, 0)]).IsEqualTo(best);
            _ = await Assert.That(actions[Choose(in Policy, actions, 400)]).IsEqualTo(leader);
            (actions[0], actions[1], actions[2]) = (actions[1], actions[2], actions[0]);
        }

        _ = await Assert.That(Choose(in Policy, [bridge, leader], 0)).IsEqualTo(1);
    }

    /// <summary>Checks that consolidation requires measured savings and bounded rise below low.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task MergeNeedsSavingsAndBoundedRise()
    {
        var host = new Host(
            "a",
            Capacity,
            new RangePlacementResources(1, 1, 3100, 1, 1),
            new RangePlacementResources(1, 1, 3500, 1, 1),
            new RangePlacementResources(1, 1, 3200, 1, 1),
            default,
            0);
        var merge = Move() with { Action = RangePlacementKind.Merge, Cost = default, ReclaimedBytes = 1, Hosts = [host] };
        _ = await Assert.That(Evaluate(in Policy, in merge, 0, out _)).IsEqualTo(Rejection.None);
        _ = await Assert.That(Evaluate(in Policy, merge with { ReclaimedBytes = 0 }, 0, out _)).IsEqualTo(Rejection.Consolidation);
        var rise = host with { Settled = host.Settled with { Cpu = 3201 } };
        _ = await Assert.That(Evaluate(in Policy, merge with { Hosts = [rise] }, 0, out _)).IsEqualTo(Rejection.Consolidation);
        var colocate = merge with { Action = RangePlacementKind.Colocate, Cost = new Cost(100, 10, 5, 1) };
        _ = await Assert.That(Evaluate(in Policy, in colocate, 0, out var projection)).IsEqualTo(Rejection.None);
        _ = await Assert.That(projection.Milliseconds).IsEqualTo(20_001L);
        _ = await Assert.That(Choose(in Policy, [colocate, merge], 0)).IsEqualTo(1);
        _ = await Assert.That(Choose(Policy with { Low = 3200 }, [merge], 0)).IsEqualTo(-1);
    }

    /// <summary>Checks that worst host can shift from cpu to network and erase apparent gain.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task NetworkCanEraseCpuGain()
    {
        var local = Hot(6000);
        var remote = new Host(
            "b",
            Capacity,
            new RangePlacementResources(1, 1, 100, 7000, 1),
            new RangePlacementResources(1, 1, 100, 9000, 1),
            new RangePlacementResources(1, 1, 100, 8000, 1),
            default,
            0);
        var move = Move() with { Hosts = [local, remote] };
        _ = await Assert.That(Evaluate(in Policy, in move, 0, out var score)).IsEqualTo(Rejection.InsufficientGain);
        _ = await Assert.That(score).IsEqualTo(new Score(8500, 9000, 8000, 344));
        _ = await Assert.That(Choose(in Policy, [move], 0)).IsEqualTo(-1);
        remote = remote with { Settled = remote.Settled with { Network = 7999 } };
        move = move with { Hosts = [remote, local] };
        _ = await Assert.That(Evaluate(in Policy, in move, 500, out score)).IsEqualTo(Rejection.None);
        _ = await Assert.That(score.Settled).IsEqualTo(7999);
        _ = await Assert.That(Evaluate(in Policy, in move, 501, out _)).IsEqualTo(Rejection.InsufficientGain);
    }

    /// <summary>Checks that reject unsafe peaks missing reports and paused policies before ranking.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task RejectUnsafePlansBeforeRanking()
    {
        var host = Hot(5000);
        var missing = host with { Node = "missing", Capacity = Capacity with { Network = 0 } };
        var lagging = host with { LagMilliseconds = 2001 };
        var unsafeMemory = host with { Peak = host.Peak with { Memory = 8000 } };
        var unsafeDisk = host with { Peak = host.Peak with { Disk = 8000 } };
        var excessive = host with { Background = host.Background with { Cpu = 1001 } };
        var move = Move();
        _ = await Assert.That(Reject(missing, lagging)).IsEqualTo(Rejection.Missing);
        _ = await Assert.That(Reject(lagging, missing)).IsEqualTo(Rejection.Missing);
        _ = await Assert.That(Reject(lagging)).IsEqualTo(Rejection.Lag);
        _ = await Assert.That(Reject(unsafeMemory)).IsEqualTo(Rejection.Peak);
        _ = await Assert.That(Reject(unsafeDisk)).IsEqualTo(Rejection.Peak);
        _ = await Assert.That(Reject(excessive)).IsEqualTo(Rejection.Background);
        _ = await Assert.That(Reject(host, host)).IsEqualTo(Rejection.Invalid);
        _ = await Assert.That(Reject(host with { Peak = default })).IsEqualTo(Rejection.Invalid);
        _ = await Assert.That(Reject(host)).IsEqualTo(Rejection.None);
        _ = await Assert.That(Choose(Policy with { Paused = true }, [move], 0)).IsEqualTo(-1);
        _ = await Assert.That(Choose(Policy with { Version = 2 }, [move], 0)).IsEqualTo(-1);
        _ = await Assert.That(Choose(in Policy, [move with { Eligible = false }], 0)).IsEqualTo(-1);
        _ = await Assert.That(Choose(in Policy, [move], -1)).IsEqualTo(-1);
        return;

        Rejection Reject(params Host[] hosts)
        {
            return Evaluate(in Policy, move with { Hosts = hosts }, 0, out _);
        }
    }

    /// <summary>Checks that tie break uses duration then bytes then stable identity then unsigned boundary.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task TieBreakUsesCostIdentityAndBoundary()
    {
        var winner = Move() with { Action = RangePlacementKind.SplitAndMove, Boundary = 1UL << 63 };
        var longer = winner with { Cost = new Cost(1, 2, 0, 0), Target = "a" };
        var larger = winner with { Cost = new Cost(2, 6, 0, 10), Target = "a" };
        var later = winner with { Target = "z", Boundary = 1 };
        var higher = winner with { Boundary = ulong.MaxValue };
        Candidate[] actions = [longer, larger, later, higher, winner];
        _ = await Assert.That(Choose(in Policy, actions, 0)).IsEqualTo(4);
        Array.Reverse(actions);
        _ = await Assert.That(Choose(in Policy, actions, 0)).IsEqualTo(0);
    }

    /// <summary>Checks that wide ratios and movement costs cannot wrap or truncate.</summary>
    /// <returns>The asynchronous test operation.</returns>
    [Test]
    public async Task WideCostsNeverWrapOrTruncate()
    {
        var maximum = new RangePlacementResources(long.MaxValue, long.MaxValue, long.MaxValue, long.MaxValue, long.MaxValue);
        _ = await Assert.That(TryPressure(maximum with { Cpu = 1 }, in maximum, out var full)).IsTrue();
        _ = await Assert.That(full).IsEqualTo(10_000);
        _ = await Assert.That(TryPressure(new RangePlacementResources(0, 0, 0, 0, 1), in maximum, out var tiny)).IsTrue();
        _ = await Assert.That(tiny).IsEqualTo(1);
        _ = await Assert.That(TryPressure(in maximum, in Capacity, out _)).IsFalse();
        _ = await Assert.That(TryPressure(default, default, out _)).IsFalse();
        var candidate = Move() with { Cost = new Cost(long.MaxValue, long.MaxValue, 0, 0) };
        _ = await Assert.That(Evaluate(in Policy, in candidate, 0, out var score)).IsEqualTo(Rejection.None);
        _ = await Assert.That(score.Milliseconds).IsEqualTo(1000L);
        _ = await Assert.That(Evaluate(in Policy, candidate with { Cost = new Cost(long.MaxValue, 1, 0, 0) }, 0, out _)).IsEqualTo(Rejection.Overflow);
        _ = await Assert.That(Evaluate(in Policy, candidate with { Cost = new Cost(1, 1, 0, long.MaxValue) }, 0, out _)).IsEqualTo(Rejection.Overflow);
        _ = await Assert.That(Evaluate(in Policy, candidate with { Cost = new Cost(1, 2, 2, 1) }, 0, out _)).IsEqualTo(Rejection.Nonconvergent);
    }

    private static Host Hot(int settled) => new(
        "a",
        Capacity,
        new RangePlacementResources(1, 1, 8500, 1, 1),
        new RangePlacementResources(1, 1, 8700, 1, 1),
        new RangePlacementResources(1, 1, settled, 1, 1),
        new RangePlacementResources(0, 0, 1000, 0, 0),
        2000);

    private static Candidate Move(int settled = 6000) => new(RangePlacementKind.Transfer, Group, Range, "b", 0, [Hot(settled)], new Cost(1, 5, 2, 10), 0, true);
}
