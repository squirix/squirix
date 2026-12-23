using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.ProtocolModel.Tests;

/// <summary>Negative controls for independent register and quorum trace replay.</summary>
public sealed class RangeResponseTraceTests
{
    private static readonly Guid Source = Id(101);
    private static readonly Guid Target = Id(102);
    private static readonly RangeResponseRound Write = new(Source, 2, 1, 10, 4, 0, 1, "cache", "key", "writer/1", "first");

    /// <summary>Enumerates every replying subset through an overlapping voter replacement.</summary>
    [Test]
    public async Task EveryJointSubsetMustWinBothMajorities()
    {
        foreach (var size in new[] { 3, 4, 5 })
        {
            var members = Members(size + 1);
            for (var mask = 0; mask < 1 << members.Length; mask++)
            {
                var trace = new RangeResponseTrace();
                var leader = members[1];
                _ = await Assert.That(trace.Establish(Source, 2, 1, in leader, members[..size], members[1..])).IsTrue();
                _ = await Assert.That(trace.Serve("cache", "key", Source, 1)).IsTrue();
                var (votes, expected) = SelectVotes(members, size, mask);
                _ = await Assert.That(trace.Apply(Write, in leader, votes)).IsEqualTo(expected);
                _ = await Assert.That(trace.Acknowledge(Write)).IsEqualTo(expected);
            }
        }
    }

    /// <summary>A success for a different request cannot turn an isolated proposal into a committed write.</summary>
    [Test]
    public async Task NoCreditForOtherItemsOrVoterIncarnations()
    {
        var voters = Members(3);
        var trace = Create(voters);
        var valid = Vote(Write, in voters[1]);
        RangeResponseReply[] invalid =
        [
            valid with { Request = Write with { Group = Target } },
            valid with { Request = Write with { Term = 1 } },
            valid with { Request = Write with { Configuration = 2 } },
            valid with { Request = Write with { Sequence = 9 } },
            valid with { Request = Write with { Ordinal = 1 } },
            valid with { Request = Write with { Operation = "other" } },
            valid with { Request = Write with { Value = "replacement" } },
            valid with { Voter = voters[1] with { Incarnation = 2 } },
            valid with { Voter = new RangeResponseVoter(Id(9), 1) },
            valid with { Voter = voters[0] },
            valid with { ResponseTerm = 1 },
            valid with { Success = false },
        ];
        foreach (var reply in invalid)
            _ = await Assert.That(trace.Apply(Write, in voters[0], [Vote(Write, in voters[0]), reply])).IsFalse();

        _ = await Assert.That(trace.Acknowledge(Write)).IsFalse();
        _ = await Assert.That(trace.Apply(Write, in voters[0], Votes(Write, voters))).IsTrue();
    }

    /// <summary>A higher term in the same response batch revokes the old authority before completion.</summary>
    [Test]
    public async Task ReplacementCannotAckDisplacedProposal()
    {
        var voters = Members(3);
        var trace = Create(voters);
        var replacement = Write with { Term = 3, Operation = "other", Value = "new", Sequence = 11 };
        var votes = Votes(Write, voters);
        _ = await Assert.That(trace.Apply(Write, in voters[0], [.. votes, Vote(replacement, in voters[2])])).IsFalse();
        _ = await Assert.That(trace.Apply(Write, in voters[0], votes)).IsFalse();
        _ = await Assert.That(trace.Establish(Source, 3, 1, in voters[1], voters)).IsTrue();
        _ = await Assert.That(trace.Apply(replacement, in voters[1], Votes(replacement, voters))).IsTrue();
        _ = await Assert.That(trace.Acknowledge(replacement)).IsTrue();
        _ = await Assert.That(trace.Acknowledge(Write)).IsFalse();
    }

    /// <summary>Changing owner cannot erase a write, authorize an old read or replay a committed effect.</summary>
    [Test]
    public async Task TransferPreservesValueAndReceipt()
    {
        var voters = Members(5);
        var trace = Create(voters);
        var leader = voters[0];
        _ = await Assert.That(trace.Apply(Write, in leader, Votes(Write, voters))).IsTrue();
        _ = await Assert.That(trace.Establish(Target, 1, 1, in leader, voters)).IsTrue();
        _ = await Assert.That(trace.Serve("cache", "key", Target, 2)).IsFalse();
        _ = await Assert.That(trace.InvokeRead("cache", "key", "read", 12)).IsTrue();
        var read = Write with { Sequence = 13, Operation = "read", Value = null };
        _ = await Assert.That(trace.Fence("cache", "key", Source, 1)).IsTrue();
        _ = await Assert.That(trace.Read(read, in leader, Votes(read, voters), 4, "first")).IsFalse();
        _ = await Assert.That(trace.Serve("cache", "key", Target, 2)).IsTrue();
        var duplicate = Write with { Group = Target, Term = 1, Index = 2, Epoch = 2, Sequence = 14 };
        _ = await Assert.That(trace.Apply(duplicate, in leader, Votes(duplicate, voters))).IsFalse();
        _ = await Assert.That(trace.Acknowledge(Write)).IsTrue();
        _ = await Assert.That(trace.Acknowledge(duplicate)).IsFalse();
        var fresh = duplicate with { Operation = "read", Value = null, Sequence = 15 };
        _ = await Assert.That(trace.Read(fresh, in leader, Votes(fresh, voters), 2, null)).IsFalse();
        fresh = fresh with { Sequence = 16 };
        _ = await Assert.That(trace.Read(fresh, in leader, Votes(fresh, voters), 2, "first")).IsTrue();
        _ = await Assert.That(trace.Read(fresh, in leader, Votes(fresh, voters), 2, "first")).IsFalse();
    }

    /// <summary>Fresh reads require a post-invocation round, current quorum and local application.</summary>
    [Test]
    public async Task StaleOrUnappliedReadCannotReturnSuccess()
    {
        var voters = Members(3);
        var trace = Create(voters);
        _ = await Assert.That(trace.InvokeRead("cache", "key", "read", 11)).IsTrue();
        var read = Write with { Operation = "read", Value = null };
        _ = await Assert.That(trace.Read(read, in voters[0], Votes(read, voters), 4, null)).IsFalse();
        read = read with { Sequence = 12 };
        _ = await Assert.That(trace.Serve("cache", "other", Source, 1)).IsTrue();
        var swapped = read with { Key = "other" };
        _ = await Assert.That(trace.Read(swapped, in voters[0], Votes(swapped, voters), 4, null)).IsFalse();
        _ = await Assert.That(trace.Read(read, in voters[0], [Vote(read, in voters[0])], 4, null)).IsFalse();
        _ = await Assert.That(trace.Read(read, in voters[0], Votes(read, voters), 3, null)).IsFalse();
        read = read with { Sequence = 13 };
        _ = await Assert.That(trace.Read(read, in voters[0], Votes(read, voters), 4, null)).IsTrue();
        _ = await Assert.That(trace.InvokeRead("cache", "key", "read", 14)).IsFalse();
    }

    /// <summary>A verified abort can release only the matching fence.</summary>
    [Test]
    public async Task AbortedTransferResumesOriginalGeneration()
    {
        var voters = Members(3);
        var trace = Create(voters);
        _ = await Assert.That(trace.Fence("cache", "key", Source, 1)).IsTrue();
        _ = await Assert.That(trace.ResumeAfterAbort("cache", "key", Source, 2)).IsFalse();
        _ = await Assert.That(trace.Apply(Write, in voters[0], Votes(Write, voters))).IsFalse();
        _ = await Assert.That(trace.ResumeAfterAbort("cache", "key", Source, 1)).IsTrue();
        _ = await Assert.That(trace.Apply(Write, in voters[0], Votes(Write, voters))).IsTrue();
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    private static RangeResponseVoter[] Members(int count)
    {
        var members = new RangeResponseVoter[count];
        for (var index = 0; index < count; index++)
            members[index] = new RangeResponseVoter(Id(index + 1), 1);
        return members;
    }

    private static (RangeResponseReply[] Votes, bool Expected) SelectVotes(RangeResponseVoter[] members, int size, int mask)
    {
        var votes = new List<RangeResponseReply>();
        var oldCount = 0;
        var newCount = 0;
        for (var index = 0; index < members.Length; index++)
        {
            if ((mask & (1 << index)) == 0)
                continue;

            votes.Add(Vote(Write, in members[index]));
            if (index < size)
                oldCount++;
            if (index > 0)
                newCount++;
        }

        var expected = oldCount * 2 > size && newCount * 2 > size;
        return ([.. votes], expected);
    }

    private static RangeResponseTrace Create(RangeResponseVoter[] voters)
    {
        var trace = new RangeResponseTrace();
        return trace.Establish(Source, 2, 1, in voters[0], voters) && trace.Serve("cache", "key", Source, 1)
            ? trace
            : throw new InvalidOperationException("Failed to establish initial authority.");
    }

    private static RangeResponseReply Vote(RangeResponseRound round, in RangeResponseVoter voter) =>
        new(round, voter, round.Term, true);

    private static RangeResponseReply[] Votes(RangeResponseRound round, RangeResponseVoter[] voters) =>
        Array.ConvertAll(voters, voter => Vote(round, in voter));
}
