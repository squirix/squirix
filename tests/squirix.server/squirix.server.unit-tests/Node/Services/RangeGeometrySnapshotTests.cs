using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Local recovery must reconcile the snapshot directory with the applied split and transfer history.</summary>
public sealed class RangeGeometrySnapshotTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Owner = Id(2);
    private static readonly Guid Remote = Id(3);
    private static readonly RangeRoute Parent = new(Id(4), 0, RangeBoundaryCodec.EndOfSpace, Owner, 1);
    private static readonly RangeRoute Left = new(Id(5), 0, 100, Owner, 2);

    private static readonly RangeRoute Right = new(Id(6), 100, Parent.End, Owner, 2);
    private static readonly RangeChange Split = new(Id(7), Id(8), 1, 1, [Parent], [Left, Right]);

    /// <summary>An abort retains both original children. A later successful split consumes exactly its own parent.</summary>
    [Test]
    public async Task AbortAndReplacementHaveDistinctIds()
    {
        var next = new RangeChange(Id(10), Id(11), 1, 1, [Left], [Left with { Id = Id(12), End = 50, Epoch = 3 }, Left with { Id = Id(13), Start = 50, Epoch = 3 }]);
        var aborted = next with
        {
            Attempt = Id(14),
            Successors = [next.Successors[0] with { Id = Id(15) }, next.Successors[1] with { Id = Id(16) }],
        };
        var fence = new RangeGeometryRecord(Cluster, aborted, 50, RangeGeometryStep.Fence, new HandoffLogPosition(5, 2), new HandoffLogPosition(5, 2));
        var cancel = fence with { Step = RangeGeometryStep.Abort, Position = new HandoffLogPosition(6, 2), Decision = new HandoffLogPosition(51, 2) };
        var image = Snapshot([Left, Right], [.. SplitFrames(Split, 2), fence.Encode(), cancel.Encode()]);
        _ = await Assert.That(Recover(image).Image.Owned[0]).IsEqualTo(Left);
        await RefuseAsync(image, [.. aborted.Successors, Right]);
        var replacement = Snapshot([.. next.Successors, Right], [.. image.History, .. SplitFrames(next, 7)]);
        _ = await Assert.That(Recover(replacement).Image.Owned.Length).IsEqualTo(3);
        await RefuseAsync(replacement, [Left, Right]);
        await RefuseAsync(replacement, [.. next.Successors]);
        var reused = next with { Successors = aborted.Successors };
        var invalid = Snapshot([.. reused.Successors, Right], [.. image.History, .. SplitFrames(reused, 7)]);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(invalid, static input => Recover(input));
    }

    /// <summary>A completed release cannot be paired with the old parent, a missing child or a forged generation.</summary>
    [Test]
    public async Task ReleasedSplitCannotRestoreParent()
    {
        var image = Snapshot([Left, Right], SplitFrames(Split, 2));
        _ = await Assert.That(Recover(image).Image.Owned.Length).IsEqualTo(2);
        await RefuseAsync(image, [Parent]);
        await RefuseAsync(image, [Left]);
        await RefuseAsync(image, [Left, Right with { Epoch = 3 }]);
        await RefuseAsync(image, [Left with { Id = Parent.Id }, Right]);
        await RefuseAsync(image, [Left with { End = 99 }, Right]);

        // Alter only the first directory entry, leaving the encoded owner proofs intact.
        var wire = image.Pack();
        var offset = wire.AsSpan().IndexOf(Left.Id.ToByteArray(true));
        _ = await Assert.That(offset).IsGreaterThan(0);
        Parent.Id.ToByteArray(true).CopyTo(wire, offset);
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(
            (image, wire),
            static input => RangeServingPrefix.Recover(Cluster, Owner.ToString("N"), 1, input.image.Applied, input.wire));
    }

    /// <summary>A complete handoff removes one child. A later return requires a new route and a later epoch.</summary>
    [Test]
    public async Task ReturningChildNeedsFreshSuccessor()
    {
        var outbound = new RangeTransferIdentity(Cluster, Id(20), Id(21), Left, Left.Start, Left.End, Remote, 1, 1, null, null);
        var freeze = new RangeTransferRecord(outbound, new HandoffLogPosition(5, 2), RangeTransferStep.Freeze, new HandoffLogPosition(5, 2), 0, ReplicaTargetStageDigest.Empty);
        var retire = freeze with
        {
            Position = new HandoffLogPosition(6, 2),
            Step = RangeTransferStep.Retire,
            Seal = new HandoffLogPosition(7, 2),
            Decision = new HandoffLogPosition(50, 2),
            Publication = new HandoffLogPosition(51, 2),
        };
        var moved = Snapshot([Right], [.. SplitFrames(Split, 2), freeze.Encode(), retire.Encode()]);
        _ = await Assert.That(Recover(moved).Image.Owned[0]).IsEqualTo(Right);
        await RefuseAsync(moved, [Left, Right]);
        await RefuseAsync(moved, [Left with { Id = Id(27), Start = 1, Epoch = 4 }, Right]);

        var away = Left with { Id = Id(22), Owner = Remote, Epoch = 3 };
        var inbound = new RangeTransferIdentity(Cluster, Id(23), Id(24), away, 0, away.End, Owner, 1, 1, null, null);
        var seal = new RangeTransferRecord(
            inbound,
            new HandoffLogPosition(7, 2),
            RangeTransferStep.Seal,
            new HandoffLogPosition(9, 3),
            0,
            ReplicaTargetStageDigest.Empty,
            Seal: new HandoffLogPosition(7, 2));
        var activation = seal with { Position = new HandoffLogPosition(8, 2), Step = RangeTransferStep.Activate, Decision = new HandoffLogPosition(55, 2) };
        var publish = activation with { Position = new HandoffLogPosition(9, 2), Step = RangeTransferStep.Publish, Publication = new HandoffLogPosition(56, 2) };
        var fresh = Left with { Id = Id(25), Epoch = 4 };
        var returned = Snapshot([fresh, Right], [.. moved.History, seal.Encode(), activation.Encode(), publish.Encode()]);
        _ = await Assert.That(Recover(returned).Image.Owned[0]).IsEqualTo(fresh);
        await RefuseAsync(returned, [Right]);
        await RefuseAsync(returned, [fresh with { Epoch = away.Epoch }, Right]);
        await RefuseAsync(returned, [fresh with { Id = Left.Id }, Right]);
        await RefuseAsync(returned, [fresh with { End = 99 }, Right]);
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);

    private static RangeServingPrefix Recover(RangeGroupImage image) => RangeServingPrefix.Recover(Cluster, Owner.ToString("N"), 1, image.Applied, image.Pack());

    private static async Task RefuseAsync(RangeGroupImage image, RangeRoute[] routes) => _ = NodeExceptionAssert.For<InvalidDataException>()
                                                                                                                .Throws(
                                                                                                                     (image, routes),
                                                                                                                     static input => Recover(
                                                                                                                         input.image with { Owned = input.routes }));

    private static RangeGroupImage Snapshot(RangeRoute[] routes, ReadOnlyMemory<byte>[] history) => new(
        Cluster,
        Owner,
        1,
        new HandoffLogPosition(1UL + ulong.CreateChecked(history.Length), 2),
        routes,
        [new RangeRejectionFloor(0, Parent.End, -1)],
        [],
        history);

    private static ReadOnlyMemory<byte>[] SplitFrames(RangeChange change, ulong index)
    {
        var reservation = 20 + (index * 5);
        var fence = new RangeGeometryRecord(Cluster, change, reservation, RangeGeometryStep.Fence, new HandoffLogPosition(index, 2), new HandoffLogPosition(index, 2));
        var apply = fence with { Step = RangeGeometryStep.Apply, Position = new HandoffLogPosition(index + 1, 2), Decision = new HandoffLogPosition(reservation + 1, 2) };
        var release = apply with { Step = RangeGeometryStep.Release, Position = new HandoffLogPosition(index + 2, 2), Publication = new HandoffLogPosition(reservation + 2, 2) };
        return [fence.Encode(), apply.Encode(), release.Encode()];
    }
}
