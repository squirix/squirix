using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Exercises authorization and progress at each durable transition of two disjoint moves.</summary>
public sealed class ParallelHandoffElectionTests
{
    /// <summary>Enumerates seven handoff boundaries, each Raft group and both replica factors.</summary>
    /// <returns>Boundary, failed group and replica factor.</returns>
    public static IEnumerable<(int Boundary, int Group, int Replicas)> Elections()
    {
        for (var boundary = 0; boundary < 7; boundary++)
            for (var group = 0; group < 3; group++)
            {
                yield return (boundary, group, 3);
                yield return (boundary, group, 5);
            }
    }

    /// <summary>Each group can lose its leader without losing a confirmed write or stalling independent work.</summary>
    /// <param name="boundary">The last completed transition of the first move.</param>
    /// <param name="group">Source, target or catalog.</param>
    /// <param name="replicas">The configured voter count.</param>
    [Test]
    [MethodDataSource(nameof(Elections))]
    public async Task ElectionAtBarrierContinuesBothMoves(int boundary, int group, int replicas)
    {
        var model = new ParallelHandoff(replicas);
        Require(model.Write(0, 0, 70) && model.Write(0, 2, 80));
        var first = model.Plan(0, 1);
        var second = model.Plan(2, 1);
        Require(model.Placement.Claim(first, second));
        for (var phase = 1; phase <= boundary; phase++)
            Advance(model, first, phase);

        var failed = group == 2 ? model.Catalog : model.Raft(group);
        var before = failed.Term;
        failed.Failover();
        var after = failed.Term;

        // Finish the second transfer first. The first cursor must stay where the failure left it.
        Require(model.Transfers.TryRecover(second));
        Require(model.Read(1, 2) is { Value: 80 } && model.Write(1, 2, 81));
        Require(model.Owner(0) == (boundary >= 5 ? 1 : 0));
        Require(model.Transfers.TryRecover(first));

        model.Raft(1).Failover();
        _ = await Assert.That(after).IsGreaterThan(before);
        _ = await Assert.That(model.Read(1, 0) is { Value: 70 } && model.Read(1, 2) is { Value: 81 }).IsTrue();
        _ = await Assert.That(model.Read(0, 0) == null && !model.Write(0, 2, 82)).IsTrue();
    }

    /// <summary>Quorum loss refuses hits, misses and writes. Unaffected data stays available during catalog loss.</summary>
    /// <param name="replicas">The configured voter count.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task QuorumLossRefusesServiceAndRecovers(int replicas)
    {
        var model = new ParallelHandoff(replicas);
        Require(model.Write(0, 0, 73) && model.Write(1, 4, 99));
        var work = model.Plan(0, 1);
        Require(model.Placement.Claim(work) && model.Transfers.Freeze(work) && model.Transfers.Seal(work));
        var catalogOnline = model.Catalog.Online;
        model.Catalog.Online = 1;
        var decideWithoutQuorum = model.Transfers.Decide(work, work);
        var stable = model.Read(1, 4);
        var source = model.Raft(0);
        var sourceOnline = source.Online;
        source.Online = 1;
        var isolateRead = model.Read(0, 0);
        var isolateMiss = model.Read(0, 1);
        var isolateWrite = model.Write(0, 1, 71);
        source.Online = sourceOnline;
        model.Catalog.Online = catalogOnline;
        model.Catalog.Failover();
        source.Failover();
        Require(model.Transfers.TryRecover(work));
        _ = await Assert.That(!decideWithoutQuorum && stable is { Value: 99 }).IsTrue();
        _ = await Assert.That(isolateRead == null && isolateMiss == null && !isolateWrite).IsTrue();
        _ = await Assert.That(model.Read(1, 0) is { Value: 73 }).IsTrue();
    }

    private static void Advance(ParallelHandoff model, ParallelHandoff.Move move, int phase) => Require(
        phase switch
        {
            1 => model.Transfers.Freeze(move),
            2 => model.Transfers.Seal(move),
            3 => model.Transfers.Decide(move, move),
            4 => model.Transfers.Prepare(move),
            5 => model.Transfers.Activate(move),
            6 => model.Transfers.Release(move),
            _ => throw new ArgumentOutOfRangeException(nameof(phase)),
        });

    private static void Require(bool condition)
    {
        if (!condition)
            throw new InvalidOperationException("The schedule did not reach its intended precondition.");
    }
}
