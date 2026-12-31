using System;
using System.IO;
using System.Security.Cryptography;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Geometry proofs are control records of exactly one range owner.</summary>
public sealed class RangeGeometryRecordTests
{
    private static readonly Guid Cluster = Id(1);
    private static readonly Guid Owner = Id(2);
    private static readonly RangeRoute Parent = new(Id(3), 0, RangeBoundaryCodec.EndOfSpace, Owner, 42);
    private static readonly HandoffLogPosition Barrier = new(2, 1);

    private static readonly HandoffLogPosition Decision = new(41, 5);
    private static readonly RangeGeometryRecord Fence = new(Cluster, Change(1), 40, RangeGeometryStep.Fence, Barrier, Barrier);

    /// <summary>Both extreme cuts retain exactly the same owner evidence after serialization.</summary>
    [Test]
    public async Task CanonicalFenceBindsEveryStep()
    {
        foreach (var cut in new[] { 1UL, ulong.MaxValue })
        {
            var fence = Fence with { Change = Change(cut) };
            var apply = fence with { Step = RangeGeometryStep.Apply, Position = new HandoffLogPosition(3, 2), Decision = Decision };
            var release = apply with { Step = RangeGeometryStep.Release, Position = new HandoffLogPosition(4, 2), Publication = new HandoffLogPosition(42, 6) };
            var abort = apply with { Step = RangeGeometryStep.Abort };
            var expected = Convert.ToHexStringLower(SHA256.HashData(fence.Encode()));
            foreach (var record in new[] { fence, apply, release, abort })
            {
                var bytes = record.Encode();
                var decoded = RangeGeometryRecord.Decode(bytes);
                _ = await Assert.That(decoded.Change.SameAs(record.Change)).IsTrue();
                _ = await Assert.That(decoded with { Change = record.Change }).IsEqualTo(record);
                _ = await Assert.That(decoded.Encode().AsSpan().SequenceEqual(bytes)).IsTrue();
                _ = await Assert.That(decoded.FenceDigest()).IsEqualTo(expected);
            }

            var early = abort with { Barrier = default };
            _ = await Assert.That(RangeGeometryRecord.Decode(early.Encode()).Barrier).IsEqualTo(default);
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(early, static input => input.FenceDigest());
        }

        var digest = Fence.FenceDigest();
        _ = await Assert.That((Fence with { Change = Change(2) }).FenceDigest()).IsNotEqualTo(digest);
        _ = await Assert.That((Fence with { Reservation = 39 }).FenceDigest()).IsNotEqualTo(digest);
        _ = await Assert.That((Fence with { Cluster = Id(9) }).FenceDigest()).IsNotEqualTo(digest);
        _ = await Assert.That((Fence with { Position = new HandoffLogPosition(2, 2), Barrier = new HandoffLogPosition(2, 2) }).FenceDigest()).IsNotEqualTo(digest);
    }

    /// <summary>Reopening the real WAL must skip geometry when rebuilding client outcomes.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ColdRecoveryDoesNotInventAnOutcome(CancellationToken token)
    {
        using var root = new TempDirectory("range-geometry");
        var group = Owner.ToString("N");
        await using (var log = Open())
        {
            await log.OpenSeededAsync(token);
            var voting = new ReplicaVotingRecord(1, 1, ["a", "b", "c"], new ReplicaVotingConfiguration(3, 7, 7));
            var first = new FollowerLogEntry(1, 1, ReplicaVotingRecordCodec.Encode(voting));
            var second = new FollowerLogEntry(2, 1, Fence.Encode());
            _ = await Assert.That((await log.AppendAsync(new FollowerLogAppendRequest("a", 1, 0, 0, 0, new[] { first }), token)).Success).IsTrue();
            _ = await Assert.That((await log.AdvanceCommitAsync(1, token)).Success).IsTrue();
            _ = await Assert.That((await log.AppendAsync(new FollowerLogAppendRequest("a", 1, 1, 1, 1, new[] { second }), token)).Success).IsTrue();
            _ = await Assert.That((await log.AdvanceCommitAsync(2, token)).Success).IsTrue();
        }

        await using var reopened = Open();
        await reopened.OpenAsync(token);
        _ = await Assert.That((await reopened.GetStatusAsync(token)).CommitIndex).IsEqualTo(2UL);
        _ = await Assert.That(await ReplicaOutcomeRecovery.RestoreAsync(reopened, TimeProvider.System, token, true)).IsEqualTo(0);
        return;

        FollowerLog Open()
        {
            return new FollowerLog(
                root,
                group,
                GroupComposition.Create(group),
                NullLogger<FollowerLog>.Instance,
                new FollowerLogOptions { LocalNodeId = "a", TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System },
                Cluster);
        }
    }

    /// <summary>Check the frame family, truncation, outer position, cluster identity and recovered proposal.</summary>
    [Test]
    public async Task OnlyExactRangeOwnerAcceptsFrame()
    {
        var bytes = Fence.Encode();
        _ = await Assert.That(ReplicaEntryPolicy.IsControlRecord(bytes)).IsTrue();
        _ = await Assert.That(ReplicaEntryPolicy.IsRangeTransfer(bytes)).IsFalse();
        _ = await Assert.That(RangeMutationCodec.HasMarker(bytes)).IsFalse();
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => RangeTransferRecord.Decode(input));
        _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => RangeGeometryRecord.Decode([.. input, 0]));
        for (var i = 0; i < bytes.Length; i++)
        {
            var length = i;
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws((bytes, length), static input => RangeGeometryRecord.Decode(input.bytes.AsSpan(0, input.length)));
        }

        var group = Owner.ToString("N");
        var policy = new ReplicaEntryPolicy(Cluster, true, 3);
        var factory = new ReplicaMutationFactory(new StubCache(), group, 2, TimeProvider.System, NullLogger.Instance) { EntryPolicy = policy };
        var frame = new FollowerLogEntry(2, 1, bytes);
        _ = await Assert.That(factory.Rebuild(frame).IsControlRecord).IsTrue();
        _ = await Assert.That(policy.IsWellFormed(Id(9).ToString("N"), in frame)).IsFalse();
        _ = await Assert.That(new ReplicaEntryPolicy(Id(8), true, 3).IsWellFormed(group, in frame)).IsFalse();
        _ = await Assert.That(new ReplicaEntryPolicy(Cluster).IsWellFormed(group, in frame)).IsFalse();
        _ = await Assert.That(policy.IsWellFormed(group, frame with { LogIndex = 3 })).IsFalse();
        _ = await Assert.That(policy.IsWellFormed(group, frame with { Term = 2 })).IsFalse();
        for (var i = 0; i < 10; i++)
        {
            byte[] corrupt = [.. bytes];
            corrupt[i] = 0xff;
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(corrupt, static input => RangeGeometryRecord.Decode(input));
            _ = await Assert.That(policy.IsWellFormed(group, frame with { Payload = corrupt })).IsFalse();
        }
    }

    /// <summary>Reject overlap, gaps, stale children, mixed ownership and malformed catalog or owner positions.</summary>
    [Test]
    public async Task RejectsMalformedProofs()
    {
        var change = Change(8);
        var left = change.Successors[0];
        var right = change.Successors[1];
        foreach (var malformed in new[]
                 {
                     change with { Parents = default },
                     change with { Successors = [left] },
                     change with { TargetConfiguration = 2 },
                     change with { Successors = [left, right with { Start = 7 }] },
                     change with { Successors = [left, right with { Start = 9 }] },
                     change with { Successors = [left, right with { End = 10 }] },
                     change with { Successors = [left, right with { Owner = Id(9) }] },
                     change with { Successors = [left, right with { Epoch = Parent.Epoch }] },
                     change with { Successors = [left, right with { Id = Parent.Id }] },
                     change with { Successors = [left, right with { Id = left.Id }] },
                     Change(0),
                 })
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(malformed, static input => (Fence with { Change = input }).Encode());

        var apply = Fence with { Step = RangeGeometryStep.Apply, Position = new HandoffLogPosition(3, 1), Decision = Decision };
        foreach (var malformed in new[]
                 {
                     Fence with { Barrier = default },
                     Fence with { Decision = Decision },
                     apply with { Position = Barrier },
                     apply with { Barrier = new HandoffLogPosition(2, 2) },
                     apply with { Decision = new HandoffLogPosition(40, 4) },
                     apply with { Publication = new HandoffLogPosition(42, 6) },
                     apply with { Step = RangeGeometryStep.Release, Publication = new HandoffLogPosition(42, 4) },
                     apply with { Step = RangeGeometryStep.Release, Publication = Decision },
                     apply with { Step = RangeGeometryStep.Abort, Decision = default },
                     apply with { Step = RangeGeometryStep.Abort, Barrier = new HandoffLogPosition(2, 0) },
                 })
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(malformed, static input => input.Encode());
    }

    /// <summary>Reject nonadjacent parents and successors which do not retire both generations under one owner.</summary>
    [Test]
    public async Task RejectsUnsafeMerge()
    {
        var change = Merge(10);
        var left = change.Parents[0];
        var right = change.Parents[1];
        var whole = change.Successors[0];
        foreach (var malformed in new[]
                 {
                     change with { Parents = [right, left] },
                     change with { Parents = [left, right with { Start = 9 }] },
                     change with { Parents = [left, right with { Start = 11 }] },
                     change with { Parents = [left, right with { Owner = Id(22) }] },
                     change with { Parents = [left, right with { Id = left.Id }] },
                     change with { Parents = [left, right with { Epoch = 0 }] },
                     change with { Parents = [left with { Epoch = ulong.MaxValue }, right] },
                     change with { Successors = [whole with { Epoch = right.Epoch }] },
                     change with { Successors = [whole with { Id = left.Id }] },
                     change with { Successors = [whole with { Id = right.Id }] },
                     change with { Successors = [whole with { Owner = Id(22) }] },
                     change with { Successors = [whole with { Start = 1 }] },
                     change with { Successors = [whole with { End = ulong.MaxValue }] },
                     change with { TargetConfiguration = 2 },
                 })
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(malformed, static input => (Fence with { Change = input }).Encode());
    }

    /// <summary>Keep the original split wire bytes and make inverse geometry a distinct, strictly decoded shape.</summary>
    [Test]
    public async Task SplitAndMergeHaveDistinctCanonicalFrames()
    {
        const string prefix = "53515233010A018001";
        const string authority = "0201" + "00000001000000000000000000000000" + "00000004000000000000000000000000" + "00000005000000000000000000000000" + "28" +
                                 "00000002000000000000000000000000" + "01";
        const string bounds = "00000000000000000000000000000000000101";
        const string pair = "000000060000000000000000000000002B000000070000000000000000000000002C";
        const string positions = "020100000000";
        const string split = prefix + "01" + authority + bounds + "000000030000000000000000000000002A" + pair + positions;
        const string merge = prefix + "02" + authority + bounds + "000000080000000000000000000000002D" + pair + positions;
        var merged = Fence with { Change = Merge(1) };
        _ = await Assert.That(Convert.ToHexString(Fence.Encode())).IsEqualTo(split);
        _ = await Assert.That(Convert.ToHexString(merged.Encode())).IsEqualTo(merge);
        foreach (var original in new[] { split, merge })
        {
            var bytes = Convert.FromHexString(original);
            _ = await Assert.That(Convert.ToHexString(RangeGeometryRecord.Decode(bytes).Encode())).IsEqualTo(original);
            bytes[9] = bytes[9] == 1 ? byte.CreateChecked(2) : byte.CreateChecked(1);
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => RangeGeometryRecord.Decode(input));
            bytes[9] = 3;
            _ = NodeExceptionAssert.For<InvalidDataException>().Throws(bytes, static input => RangeGeometryRecord.Decode(input));
        }

        foreach (var cut in new[] { 1UL, ulong.MaxValue })
        {
            var fence = Fence with { Change = Merge(cut) };
            var apply = fence with { Step = RangeGeometryStep.Apply, Position = new HandoffLogPosition(3, 2), Decision = Decision };
            var release = apply with { Step = RangeGeometryStep.Release, Position = new HandoffLogPosition(4, 2), Publication = new HandoffLogPosition(42, 6) };
            var abort = apply with { Step = RangeGeometryStep.Abort };
            foreach (var item in new[] { fence, apply, release, abort })
            {
                var decoded = RangeGeometryRecord.Decode(item.Encode());
                _ = await Assert.That(decoded.Change.SameAs(item.Change)).IsTrue();
                _ = await Assert.That(decoded with { Change = item.Change }).IsEqualTo(item);
                _ = await Assert.That(decoded.FenceDigest()).IsEqualTo(fence.FenceDigest());
            }
        }
    }

    private static RangeChange Change(ulong cut) =>
        new(Id(4), Id(5), 1, 1, [Parent], [new RangeRoute(Id(6), 0, cut, Owner, 43), new RangeRoute(Id(7), cut, Parent.End, Owner, 44)]);

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);

    private static RangeChange Merge(ulong cut) => new(Id(4), Id(5), 1, 1, Change(cut).Successors, [Parent with { Id = Id(8), Epoch = 45 }]);
}
