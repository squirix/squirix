using System;
using System.IO;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster;

/// <summary>Checks what a newer catalog checkpoint may omit from its transfer history.</summary>
public sealed class CatalogCheckpointSuccessorTests
{
    private static readonly Guid Cluster = new(1, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Source = new(2, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Target = new(3, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly Guid Other = new(4, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
    private static readonly HandoffBoundary Upper = new("ff", "aa");

    /// <summary>An accepted decision cannot disappear while the slot still belongs to the source.</summary>
    [Test]
    public void RejectsLostCommittedTransfer()
    {
        var current = Decided(Upper);
        Reject(current, current with { Revision = 13, Transfers = [] });
        Reject(current, current with { Revision = 13, Transfers = [current.Transfers[0] with { Batch = null }] });
        var wrongOwner = current.Slots!.Move(0, current.Slots.Find(0), Other, 13);
        Reject(current, current with { Revision = 13, Slots = wrongOwner, Transfers = [] });
    }

    /// <summary>Activation can advance a cursor or publish a new owner, including across skipped snapshots.</summary>
    [Test]
    public void AcceptsCommittedTransferProgress()
    {
        var partial = Decided(Upper);
        partial.ValidateSuccessor(partial with { Revision = 13 });
        var progressed = partial.Transfers[0] with { Cursor = Upper, CursorIndex = 13, Batch = null };
        partial.ValidateSuccessor(partial with { Revision = 13, Transfers = [progressed] });
        Reject(partial, partial with
        {
            Revision = 13,
            Transfers = [progressed with { Cursor = new HandoffBoundary("ff", "01") }],
        });

        var final = Decided(null);
        var target = final.Slots!.Move(0, final.Slots.Find(0), Target, 13);
        final.ValidateSuccessor(final with { Revision = 13, Slots = target, Transfers = [] });
        var returned = target.Move(0, target.Find(0), Source, 14);
        final.ValidateSuccessor(final with { Revision = 14, Slots = returned, Transfers = [] });
    }

    private static CatalogCheckpoint Decided(HandoffBoundary? upper)
    {
        var slots = new CatalogSlotMap(5, [new CatalogSlotRange(0, RedisHashSlot.Count, Source, 1)]);
        var decision = new CatalogTransferDecision(new HandoffLogPosition(4, 1), new HandoffLogPosition(8, 2), new string('a', 64));
        return new CatalogCheckpoint(Cluster, 12, slots, null)
        {
            Transfers = [new CatalogTransferClaim(0, Source, Target, 1, 6, Batch: new CatalogTransferBatch(9, upper, decision, 12))],
        };
    }

    private static void Reject(CatalogCheckpoint current, CatalogCheckpoint successor) =>
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws((current, successor), static pair => pair.current.ValidateSuccessor(pair.successor));
}
