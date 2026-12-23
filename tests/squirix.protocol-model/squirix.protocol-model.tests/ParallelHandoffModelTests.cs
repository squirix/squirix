using System;
using System.Collections.Generic;
using System.Diagnostics.CodeAnalysis;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Exercises the parallel rebalance matrix with repeatable schedules and one removed guard at a time.</summary>
public sealed partial class ParallelHandoffModelTests
{
    /// <summary>Enumerates every matrix row at each supported replication factor in this model.</summary>
    /// <returns>Matrix row and data voter count.</returns>
    public static IEnumerable<(int Row, int Replicas)> Schedules()
    {
        for (var row = 1; row <= 24; row++)
        {
            yield return (row, 3);
            yield return (row, 5);
        }
    }

    /// <summary>The guarded schedule succeeds and the same schedule detects a missing guard.</summary>
    /// <param name="row">The X matrix row number.</param>
    /// <param name="replicas">The number of voters.</param>
    [Test]
    [MethodDataSource(nameof(Schedules))]
    public async Task ParallelTransferPreservesSafety(int row, int replicas) =>
        _ = await Assert.That(Replay(row, replicas, ParallelHandoff.BaseRanges())).IsTrue();

    /// <summary>A continuation must name the exact predecessor, including the namespace and key at a shared hash.</summary>
    /// <param name="replicas">The number of voters.</param>
    [Test]
    [Arguments(3)]
    [Arguments(5)]
    public async Task ClaimAndSealBindTheExactLineageAndCursor(int replicas)
    {
        var geometry = ParallelHandoff.BaseRanges();
        var old = new ParallelHandoff(replicas, geometry: geometry).Plan(0, 1);
        geometry[0] = geometry[0] with { Id = new Guid(91, 0, 0, new byte[8]) };
        var m = new ParallelHandoff(replicas, geometry: geometry);
        _ = await Assert.That(m.Placement.Claim(old)).IsFalse();
        var skipped = m.Plan(1, 1);
        _ = await Assert.That(m.Placement.Claim(skipped)).IsFalse();
        var first = m.Plan(0, 1);
        Require(first.Batch.Through != null);
        var cursor = first.Batch.Through.GetValueOrDefault();
        var variants = new[]
        {
            first.Batch with { Parent = old.Batch.Parent },
            first.Batch with { Through = cursor with { Cache = "other" } },
            first.Batch with { Through = cursor with { Key = cursor.Key + "!" } },
        };
        foreach (var batch in variants)
        {
            var stale = new ParallelHandoff.Move(first.Key, first.Source, first.Target, first.Epoch, first.Id, batch);
            _ = await Assert.That(m.Placement.Claim(stale)).IsFalse();
        }

        Require(m.Placement.Claim(first) && m.Transfers.Freeze(first) && m.Transfers.Seal(first));
        Require(first.Seal != null);
        var seal = first.Seal;
        m.Catalog.Failover();
        foreach (var batch in variants)
            _ = await Assert.That(m.Transfers.Decide(first, seal with { Batch = batch })).IsFalse();
        Complete(m, first);
        _ = await Assert.That(m.Placement.Claim(skipped)).IsFalse();
        _ = await Assert.That(m.Placement.Claim(m.Plan(1, 2))).IsFalse();
        var tail = Freeze(m, 1);
        _ = await Assert.That(tail.Batch.After == cursor && tail.Batch.Through == null).IsTrue();
        Complete(m, tail);
        var published = m.Plan(0, 0).Batch.Parent;
        _ = await Assert.That(m.RangeRoutable(0) && m.Owner(0) == 1 && m.Owner(1) == 1).IsTrue();
        _ = await Assert.That(published.Id != geometry[0].Id && published.Epoch == geometry[0].Epoch + 1).IsTrue();
    }

    internal static bool Replay(int row, int replicas, GeometrySpan[] geometry)
    {
        var guarded = Exercise(row, new ParallelHandoff(replicas, 0, geometry));
        var broken = Exercise(row, new ParallelHandoff(replicas, row, geometry));
        return guarded && !broken;
    }

    private static bool Exercise(int row, ParallelHandoff m) => row switch
    {
        1 => Authority.CompositeOverlap(m),
        2 => Authority.StaleCatalogMap(m),
        3 => Authority.CursorHole(m),
        4 => Authority.DisplacedAcknowledgment(m),
        5 => Authority.ReadAtRevokedSource(m),
        6 => Authority.TerminalDecision(m),
        7 => Authority.MixedProofs(m),
        8 => Authority.PartialActivation(m),
        9 => Authority.JointElection(m),
        10 => Authority.SnapshotAges(m),
        11 => Authority.IndependentRetention(m),
        12 => Authority.OldCleanup(m),
        13 => Recovery.RetryAtTarget(m),
        14 => Recovery.AtomicAcrossFence(m),
        15 => Recovery.MaintenanceAcrossFence(m),
        16 => Recovery.StaleAfterCollection(m),
        17 => Recovery.NeighboringActivation(m),
        18 => Recovery.CompositeAppliedPrefix(m),
        19 => Recovery.RevocationAfterRelease(m),
        20 => Recovery.MixedSnapshotChunks(m),
        21 => Recovery.OldReadRound(m),
        22 => Recovery.RetryAfterCollection(m),
        23 => Recovery.ExpiryAndElection(m),
        24 => Recovery.RecoverableSeal(m),
        _ => throw new ArgumentOutOfRangeException(nameof(row)),
    };

    private static ParallelHandoff.Move Claim(ParallelHandoff m, int key, int group = 1)
    {
        var move = m.Plan(key, group);
        Require(m.Placement.Claim(move));
        return move;
    }

    private static ParallelHandoff.Move Freeze(ParallelHandoff m, int key, int group = 1)
    {
        var move = Claim(m, key, group);
        Require(m.Transfers.Freeze(move));
        return move;
    }

    private static void Complete(ParallelHandoff m, ParallelHandoff.Move move) => Require(m.Transfers.TryRecover(move));

    private static void Require([DoesNotReturnIf(false)] bool condition)
    {
        if (!condition)
            throw new InvalidOperationException("The schedule did not reach its intended precondition.");
    }

    private static bool Value(ParallelHandoff m, int group, int key, int? value) =>
        m.Read(group, key) is { } reply && reply.Value == value;

    private static class Authority
    {
        internal static bool CompositeOverlap(ParallelHandoff m)
        {
            var first = m.Plan(0, 1);
            var rival = m.Plan(0, 2);
            var neighbor = m.Plan(2, 1);
            Require(m.Placement.Claim(first, rival, neighbor));
            m.Catalog.Failover();
            var delayedClaimAccepted = m.Placement.Claim(rival);
            var losingFenceInstalled = m.Transfers.Freeze(rival);
            Require(m.Transfers.Freeze(neighbor));
            Complete(m, neighbor);
            return !delayedClaimAccepted && !losingFenceInstalled && m.Owner(0) == 0 && m.Owner(2) == 1;
        }

        internal static bool StaleCatalogMap(ParallelHandoff m)
        {
            var revision = m.Revision;
            var delayedOwner = m.Owner(2);
            var before = m.Generation(2);
            var control = m.Generation(4);
            var a = Freeze(m, 0);
            Complete(m, Freeze(m, 2));
            m.Catalog.Failover();
            var accepted = m.Placement.PublishPlan(revision, delayedOwner, 2);
            Complete(m, a);
            return !accepted && m.Owner(2) == 1 && m.Generation(2) == before + 1 && m.Generation(4) == control;
        }

        internal static bool CursorHole(ParallelHandoff m)
        {
            var first = Freeze(m, 0);
            var last = Freeze(m, 2);
            Complete(m, last);
            m.Catalog.Failover();
            var skips = m.Placement.TerminateRange(first, last);
            var sameRange = m.Placement.Claim(m.Plan(1, 1));
            return !skips && !sameRange && m.Owner(0) == 0 && m.Owner(2) == 1 &&
                !m.RangeRoutable(2) && m.Transfers.TryRecover(first);
        }

        internal static bool DisplacedAcknowledgment(ParallelHandoff m)
        {
            var source = m.Raft(0);
            Require(m.Write(0, 0, 10));
            var delayed = source.Propose(() => m.ApplyWrite(0, 0, 13));
            source.Failover();
            var replacement = source.Propose(() => m.ApplyWrite(0, 2, 21));
            Require(replacement.Index == delayed.Index && replacement.Term > delayed.Term && source.Commit(replacement));
            source.ApplyAll();
            var a = Freeze(m, 0);
            var b = Freeze(m, 2);
            source.Failover();
            var wrongAck = source.Recognizes(delayed, 0, m.Broken(4));
            var postFence = m.Write(0, 0, 14);
            Complete(m, a);
            Complete(m, b);
            return !wrongAck && !postFence && Value(m, 1, 0, 10) && Value(m, 1, 2, 21);
        }

        internal static bool ReadAtRevokedSource(ParallelHandoff m)
        {
            Require(m.Write(0, 0, 10));
            var a = m.BeginRead(0, 0);
            var b = m.BeginRead(0, 2);
            var aProof = m.Confirm(in a).GetValueOrDefault();
            var bProof = m.Confirm(in b).GetValueOrDefault();
            Require(aProof.Request.Invocation == a.Invocation && bProof.Request.Invocation == b.Invocation);
            Complete(m, Freeze(m, 0));
            Complete(m, Freeze(m, 2));
            Require(m.Write(1, 0, 11) && m.Write(1, 2, 22));
            m.Raft(0).Failover();
            return m.Lookup(in a, in aProof) == null && m.Lookup(in b, in bProof) == null && Value(m, 1, 0, 11) && Value(m, 1, 2, 22);
        }

        internal static bool TerminalDecision(ParallelHandoff m)
        {
            var a = Freeze(m, 0);
            var b = Claim(m, 2);
            Require(m.Transfers.Seal(a));
            m.Catalog.Failover();
            Require(m.Transfers.Decide(a, a) && m.Transfers.Abort(b));
            var secondDecision = m.Transfers.Abort(a) || m.Transfers.Decide(b, a);
            var early = m.Transfers.Reopen(b);
            Require(m.Transfers.Invalidate(b));
            if (!early)
                Require(m.Transfers.Reopen(b));

            m.Raft(0).Failover();
            var oldFreeze = m.Transfers.Freeze(b);
            Complete(m, a);
            return !secondDecision && !early && !oldFreeze && m.Write(0, 2, 25) && m.Read(0, 0) == null;
        }

        internal static bool MixedProofs(ParallelHandoff m)
        {
            var a = Freeze(m, 0);
            var b = Freeze(m, 2);
            Require(m.Transfers.Seal(a) && m.Transfers.Seal(b));
            m.Raft(1).Failover();
            m.Catalog.Failover();
            var seal = a.Seal;
            Require(seal != null);
            var mixed = m.Transfers.Decide(a, b) ||
                m.Transfers.Decide(a, seal with { Batch = seal.Batch with { Parent = b.Batch.Parent } }) ||
                m.Transfers.Decide(a, seal with { Batch = seal.Batch with { Through = b.Batch.Through } }) ||
                m.Transfers.Decide(a, seal with { TargetConfiguration = seal.TargetConfiguration + 1 }) ||
                m.Transfers.Decide(a, seal with { Content = 128 }) ||
                m.Transfers.Decide(a, seal with { Image = seal.Image + 1 });
            Complete(m, a);
            Complete(m, b);
            return !mixed && m.Owner(0) == 1 && m.Owner(2) == 1;
        }

        internal static bool PartialActivation(ParallelHandoff m)
        {
            Require(m.Increment(0, 0, 42, 17) == 17);
            var a = Freeze(m, 0);
            var b = Freeze(m, 2);
            Require(m.Transfers.Seal(a) && m.Transfers.Decide(a, a) && m.Transfers.Prepare(a));
            m.Raft(1).Failover();
            var exposed = m.Transfers.Activate(a, true) || m.Read(1, 0) != null;
            Complete(m, a);
            Complete(m, b);
            Require(m.Write(1, 0, 18));
            m.Raft(1).Failover();
            var replay = m.Transfers.Activate(a);
            return !exposed && !replay && Value(m, 1, 0, 18) && m.Increment(1, 0, 42, 17) == 17;
        }

        internal static bool JointElection(ParallelHandoff m)
        {
            var a = Freeze(m, 0);
            var b = Claim(m, 2);
            m.Transfers.Pin(b);
            Require(m.Transfers.Seal(a));
            var target = m.Raft(1);
            target.BeginJoint();
            var eligibleTooEarly = target.Elect(target.Replacement, m.Broken(9));
            Require(target.CatchUpLearner() && target.FinalizeJoint() && target.Elect(target.Replacement));
            Complete(m, a);
            Require(m.Transfers.Freeze(b));
            Complete(m, b);
            return !eligibleTooEarly && target.Leader == target.Replacement && m.Owner(0) == 1 && m.Owner(2) == 1;
        }

        internal static bool SnapshotAges(ParallelHandoff m)
        {
            var before = m.Generation(0);
            Require(m.Write(0, 0, 10));
            Complete(m, Freeze(m, 0));
            Require(m.Write(1, 0, 20));
            Complete(m, Freeze(m, 2));
            m.Catalog.Failover();
            m.Raft(1).Failover();
            var regressed = m.RestoreOldSnapshot(1, 0, before, 10);
            return !regressed && Value(m, 1, 0, 20) && m.Read(0, 0) == null;
        }

        internal static bool IndependentRetention(ParallelHandoff m)
        {
            var a = Claim(m, 0);
            m.Transfers.Pin(a);
            Require(m.Write(0, 0, 20));
            var b = Claim(m, 2);
            m.Transfers.Pin(b);
            Require(m.Write(0, 2, 22) && m.Transfers.Freeze(b));
            Complete(m, b);
            m.Raft(0).Failover();
            m.Transfers.CompactJournal();
            Require(m.Transfers.Freeze(a));
            return m.Transfers.TryRecover(a) && Value(m, 1, 0, 20) && Value(m, 1, 2, 22);
        }

        internal static bool OldCleanup(ParallelHandoff m)
        {
            Require(m.Write(0, 0, 10));
            var old = Freeze(m, 0);
            Complete(m, old);
            var b = Freeze(m, 2);
            Complete(m, Freeze(m, 1));
            Complete(m, Freeze(m, 0, 0));
            Require(m.Write(0, 0, 30));
            m.Raft(0).Failover();
            var cleaned = m.Transfers.Release(old);
            Complete(m, b);
            return !cleaned && Value(m, 0, 0, 30) && m.Owner(2) == 1;
        }
    }
}
