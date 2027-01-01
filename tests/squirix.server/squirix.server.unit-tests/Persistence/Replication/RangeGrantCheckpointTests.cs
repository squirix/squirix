using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Persistence.Replication;

/// <summary>Checks group-local capacity recovery with a retained movement history.</summary>
public sealed class RangeGrantCheckpointTests
{
    private static readonly Guid Donor = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly HandoffLogPosition Prefix = new(9, 3);
    private static readonly Guid Recipient = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    /// <summary>Units remain unavailable after a debit without terminal proof.</summary>
    [Test]
    public async Task DebitNeedsFreezeAndDecisionBeforeCredit()
    {
        var move = Occupied() with { Decision = null, Settlement = null };
        var state = new RangeGrantState("cache", 1, 1, 1, 0, 0, [move]);
        var bytes = RangeGrantCheckpoint.Pack(Donor, Prefix, [state]);
        var restored = RangeGrantCheckpoint.Unpack(Donor, Prefix, bytes);
        _ = await Assert.That(restored[0].History[0].Settled).IsFalse();
        _ = await Assert.That(restored[0].Effective).IsEqualTo(0);
        RangeGrantState[] invalid =
        [
            state with { Charged = 1 },
            state with { Effective = 1 },
            state with { History = [move with { Freeze = null }] },
            state with { History = [move with { Settlement = Prefix }] },
            state with { History = [move with { DonorRevision = 1 }] },
            state with { History = [move with { Decision = new HandoffLogPosition(12, 3), Seal = null }] },
        ];
        foreach (var item in invalid)
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(item, static input => _ = RangeGrantCheckpoint.Pack(Donor, Prefix, [input]));
    }

    /// <summary>Rejects replacement, truncation and stale prefixes even for unlimited caches.</summary>
    [Test]
    public async Task GroupAndAppliedPositionAreBound()
    {
        var full = new RangeGrantState("cache", 7, 101, 101, 101, 101, []);
        var bytes = RangeGrantCheckpoint.Pack(Donor, Prefix, [full]);
        _ = await Assert.That(RangeGrantCheckpoint.Unpack(Donor, Prefix, bytes)[0].Effective).IsEqualTo(101);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RangeGrantCheckpoint.Unpack(Recipient, Prefix, input));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RangeGrantCheckpoint.Unpack(Donor, new HandoffLogPosition(9, 4), input));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => _ = RangeGrantCheckpoint.Unpack(Donor, Prefix, [.. input, 0]));
        for (var length = 0; length < bytes.Length; length++)
        {
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
                (bytes, length),
                static state => _ = RangeGrantCheckpoint.Unpack(Donor, Prefix, state.bytes.AsSpan(0, state.length)));
        }

        var unlimited = RangeGrantCheckpoint.Pack(Donor, Prefix, []);
        _ = await Assert.That(RangeGrantCheckpoint.Unpack(Donor, Prefix, unlimited)).IsEmpty();
    }

    /// <summary>Credit and refund recover different balances while retaining the same attempt identity.</summary>
    /// <param name="aborted">Whether the catalog decided to abort.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task SettledMovementCannotBeReused(bool aborted)
    {
        var move = Occupied() with { Aborted = aborted };
        foreach (var group in new[] { Donor, Recipient })
        {
            var balance = group == Donor == aborted ? 1 : 0;
            var state = new RangeGrantState("cache", 1, 1, group == Donor ? 1 : 0, balance, balance, [move]);
            var bytes = RangeGrantCheckpoint.Pack(group, Prefix, [state]);
            var recovered = RangeGrantCheckpoint.Unpack(group, Prefix, bytes);
            _ = await Assert.That(recovered[0].History[0]).IsEqualTo(move);
            _ = await Assert.That(recovered[0].Effective).IsEqualTo(balance);
            var duplicate = move with
            {
                Reservation = new HandoffLogPosition(21, 3),
                Decision = new HandoffLogPosition(22, 3),
                Applied = Prefix,
                DonorRevision = 1,
                RecipientRevision = 1,
                Aborted = !aborted,
            };
            var invalid = state with { History = [move, duplicate], Effective = 1 - balance, Charged = 0 };
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((group, invalid), static state => _ = RangeGrantCheckpoint.Pack(state.group, Prefix, [state.invalid]));
        }
    }

    private static RangeGrantOperation Occupied() => new(
        new Guid(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0),
        Donor,
        0,
        Recipient,
        0,
        1,
        "key",
        new HandoffLogPosition(10, 2),
        new HandoffLogPosition(1, 1),
        new HandoffLogPosition(2, 1),
        new HandoffLogPosition(3, 1),
        new HandoffLogPosition(11, 2),
        false,
        new HandoffLogPosition(4, 2),
        new HandoffLogPosition(8, 3));
}
