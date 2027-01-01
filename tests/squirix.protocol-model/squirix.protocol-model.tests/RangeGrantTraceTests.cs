using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

public sealed class RangeGrantTraceTests
{
    private static readonly Guid Attempt = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Source = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly RangeGrantMove Move = new("a", Attempt, 1, Source, 0, Target, 0, 1, "key");
    private static readonly Guid NextAttempt = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 1);

    [Test]
    public async Task GrantRequiresExactNonemptyAttempt()
    {
        var trace = new RangeGrantTrace("a", 1, 1, Source, "key");
        _ = await Assert.That(trace.Apply(Move with { Attempt = Guid.Empty }, RangeGrantStep.Reserve)).IsFalse();
        _ = await Assert.That(trace.Apply(Move, RangeGrantStep.Reserve)).IsTrue();
        _ = await Assert.That(trace.Apply(Move with { Attempt = NextAttempt }, RangeGrantStep.Freeze)).IsFalse();
        _ = await Assert.That(trace.Apply(Move, RangeGrantStep.Freeze)).IsTrue();
    }

    [Test]
    public async Task NamespacesCannotShareDebitOrCredit()
    {
        var first = new RangeGrantTrace("a", 1, 1, Source, "key");
        var other = new RangeGrantTrace("b", 3, 1, Source, "key");
        _ = await Assert.That(first.Apply(Move with { Key = null }, RangeGrantStep.Reserve)).IsFalse();
        _ = await Assert.That(first.Apply(Move, RangeGrantStep.Reserve)).IsTrue();
        _ = await Assert.That(first.Apply(Move, RangeGrantStep.Debit)).IsFalse();
        _ = await Assert.That(first.Apply(Move, RangeGrantStep.Abort)).IsTrue();
        _ = await Assert.That(first.Apply(Move, RangeGrantStep.Freeze)).IsFalse();
        _ = await Assert.That(other.Apply(Move, RangeGrantStep.Reserve)).IsFalse();
        _ = await Assert.That(other.Apply(Move with { Cache = "b" }, RangeGrantStep.Reserve)).IsTrue();
        _ = await Assert.That(other.Apply(Move, RangeGrantStep.Freeze)).IsFalse();
        _ = await Assert.That(other.Balance(Source)).IsEqualTo(3);
        _ = await Assert.That(first.Balance(Source)).IsEqualTo(1);
    }

    [Test]
    [Arguments(false, false)]
    [Arguments(false, true)]
    [Arguments(true, false)]
    [Arguments(true, true)]
    public async Task OccupiedGrantSurvivesEveryCrashCut(bool commit, bool redeliver)
    {
        RangeGrantStep[] steps =
        [
            RangeGrantStep.Reserve,
            RangeGrantStep.Freeze,
            RangeGrantStep.Debit,
            RangeGrantStep.Seal,
            commit ? RangeGrantStep.Commit : RangeGrantStep.Abort,
            commit ? RangeGrantStep.Credit : RangeGrantStep.Refund,
        ];
        var winner = commit ? Target : Source;
        var conflict = commit ? RangeGrantStep.Abort : RangeGrantStep.Commit;
        var wrongSettlement = commit ? RangeGrantStep.Refund : RangeGrantStep.Credit;
        for (var cut = 0; cut <= steps.Length; cut++)
        {
            var recovered = await RecoverAsync(steps, cut, conflict, redeliver);

            _ = await Assert.That(recovered.Apply(Move with { Key = "other" }, steps[^1])).IsFalse();
            _ = await Assert.That(recovered.Apply(Move with { Units = 2 }, steps[^1])).IsFalse();
            _ = await Assert.That(recovered.Apply(Move, conflict)).IsFalse();
            _ = await Assert.That(recovered.Owns(winner, "key")).IsTrue();
            _ = await Assert.That(recovered.Matches(0, 0, new Dictionary<Guid, int> { [winner] = 1 })).IsTrue();
            _ = await Assert.That(recovered.Matches(0, 0, new Dictionary<Guid, int> { [winner] = 2 })).IsFalse();
            _ = await Assert.That(recovered.Apply(Move, wrongSettlement)).IsFalse();
        }
    }

    [Test]
    public async Task RetiredDonorCannotReuseUnits()
    {
        var trace = new RangeGrantTrace("a", 101, 1, Source);
        var reclaim = Move with { Key = null, Recipient = Guid.Empty, Units = 101 };
        _ = await Assert.That(trace.Apply(reclaim, RangeGrantStep.Reserve)).IsTrue();
        _ = await Assert.That(trace.Apply(reclaim, RangeGrantStep.Debit)).IsTrue();
        _ = await Assert.That(trace.Retire(Source)).IsFalse();
        _ = await Assert.That(trace.Apply(reclaim with { Configuration = 2 }, RangeGrantStep.Commit)).IsFalse();
        _ = await Assert.That(trace.Apply(reclaim, RangeGrantStep.Commit)).IsTrue();
        _ = await Assert.That(trace.Apply(reclaim, RangeGrantStep.Credit)).IsTrue();
        _ = await Assert.That(trace.Retire(Source)).IsTrue();
        _ = await Assert.That(trace.Apply(reclaim, RangeGrantStep.Credit)).IsTrue();
        _ = await Assert.That(trace.Apply(reclaim, RangeGrantStep.Refund)).IsFalse();
        _ = await Assert.That(trace.Matches(0, 101, new Dictionary<Guid, int>())).IsTrue();
        var grant = reclaim with { Donor = Guid.Empty, Recipient = Target, Attempt = NextAttempt };
        _ = await Assert.That(trace.Apply(grant, RangeGrantStep.Reserve)).IsFalse();
        grant = grant with { DonorRevision = 1 };
        _ = await Assert.That(trace.Apply(grant with { Recipient = Source, RecipientRevision = 1 }, RangeGrantStep.Reserve)).IsFalse();
        _ = await Assert.That(trace.Apply(grant, RangeGrantStep.Reserve)).IsTrue();
    }

    [Test]
    public async Task SpendingRequiresEvidenceInEveryOrder()
    {
        RangeGrantStep[] steps = [RangeGrantStep.Debit, RangeGrantStep.Seal, RangeGrantStep.Commit, RangeGrantStep.Credit];
        var schedules = 0;
        var valid = 0;
        foreach (var order in Permute(steps, 0))
        {
            var trace = new RangeGrantTrace("a", 3, 1, Source, "key");
            _ = await Assert.That(trace.Apply(Move, RangeGrantStep.Reserve)).IsTrue();
            _ = await Assert.That(trace.Apply(Move, RangeGrantStep.Freeze)).IsTrue();
            schedules++;
            var accepted = true;
            foreach (var step in order)
            {
                if (!trace.Apply(Move, step))
                {
                    accepted = false;
                    break;
                }

                _ = await Assert.That(trace.Balance(Source) + trace.Balance(Target) + trace.Transit).IsEqualTo(3);
            }

            if (accepted)
                valid++;
            _ = await Assert.That(trace.Owns(Target, "key")).IsEqualTo(accepted);
        }

        _ = await Assert.That(schedules).IsEqualTo(24);
        _ = await Assert.That(valid).IsEqualTo(1);
    }

    private static IEnumerable<RangeGrantStep[]> Permute(RangeGrantStep[] steps, int index)
    {
        if (index == steps.Length)
            yield return steps;
        for (var i = index; i < steps.Length; i++)
        {
            (steps[index], steps[i]) = (steps[i], steps[index]);
            foreach (var order in Permute(steps, index + 1))
                yield return order;
            (steps[index], steps[i]) = (steps[i], steps[index]);
        }
    }

    private static async Task<RangeGrantTrace> RecoverAsync(RangeGrantStep[] steps, int cut, RangeGrantStep conflict, bool redeliver)
    {
        var recovered = new RangeGrantTrace("a", 1, 1, Source, "key");
        for (var i = 0; i < cut; i++)
            _ = await Assert.That(recovered.Apply(Move, steps[i])).IsTrue();

        // After reconstructing the prefix the replacement leader can proceed without any client retransmission.
        _ = await Assert.That(recovered.Transit).IsEqualTo(cut is >= 3 and < 6 ? 1 : 0);
        if (cut == 5)
            _ = await Assert.That(recovered.Apply(Move, conflict)).IsFalse();
        for (var i = redeliver ? 0 : cut; i < steps.Length; i++)
            _ = await Assert.That(recovered.Apply(Move, steps[i])).IsTrue();

        return recovered;
    }
}
