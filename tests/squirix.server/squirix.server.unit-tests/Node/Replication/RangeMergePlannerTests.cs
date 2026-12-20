using System;
using System.IO;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.Cluster.Dynamic.RangeMergePlanner;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>AR09/10/37. A transfer is independently durable. Only a fresh evaluation can reserve a merge.</summary>
public sealed class RangeMergePlannerTests
{
    private static readonly Guid A = Id(2);
    private static readonly Guid B = Id(3);
    private static readonly RangeRoute Left = new(Id(4), 0, 1UL << 63, A, 3);
    private static readonly RangeRoute Right = new(Id(5), 1UL << 63, RangeBoundaryCodec.EndOfSpace, B, 8);
    private static readonly Request Input = new(Id(1), 13, Id(6), Id(7), Id(8), 3_000, 10_000, 1_100);
    private static readonly Projection ToLeft = new(13, Left.Id, Right.Id, 20_000, A, true, true, 7_000, 3_100, 256, new(10_000, 11_000, 1_000, 100));

    /// <summary>Recheck pressure, history, cooldown and configuration after normal publication and cleanup.</summary>
    [Test]
    public async Task ReplanAfterColocation()
    {
        var state = Create(Left, Right);
        var direct = new RangeChange(Input.Plan, Input.Attempt, 1, 1, [Left, Right],
            [Left with { Id = Input.Successor, End = Right.End, Epoch = 9 }]);
        var forbidden = new RangeCatalogCommand(RangeCatalogAction.Reserve, 13, direct);
        _ = await Assert.That(RangeDecisionLedger.Apply(state, forbidden, 14, 3).Revision).IsEqualTo(13UL);
        _ = await Assert.That(Plan(state, Input, Cold(Left), Cold(Right), [ToLeft], out var reserve)).IsEqualTo(Result.Colocate);
        var move = reserve!.Change!;
        _ = await Assert.That(move.IsTransfer).IsTrue();
        _ = await Assert.That(move.Parents[0]).IsEqualTo(Right);
        var moved = Right with { Id = Input.Successor, Owner = A, Epoch = 9 };
        _ = await Assert.That(move.Successors[0]).IsEqualTo(moved);
        var held = Apply(state, reserve);
        var decided = Apply(held, new(RangeCatalogAction.Commit, 14, move, new(100, 4), new(80, 5), new string('a', 64)));
        var published = Apply(decided, new(RangeCatalogAction.Publish, 15, move, Decision: 15, Applied: new(82, 5)));
        var merge = Input with { Attempt = Id(9), Successor = Id(10), Revision = 16 };
        var local = ToLeft with { Cost = default, Revision = 16, Right = moved.Id };
        _ = await Assert.That(Plan(published, merge, Cold(Left, 16), Cold(moved, 16), [local], out _)).IsEqualTo(Result.Conflict);
        var released = Apply(published, new(RangeCatalogAction.Release, 16, move, Decision: 15, Cleanup: new(102, 4)));
        merge = merge with { Revision = 17 };
        var fresh = local with { Revision = 17 };
        var left = Cold(Left, 17);
        var right = Cold(moved, 17);
        _ = await Assert.That(Plan(released, Input, Cold(Left), Cold(Right), [ToLeft], out _)).IsEqualTo(Result.Stale);
        _ = await Assert.That(Plan(released, merge, left, Cold(Right, 17), [fresh], out _)).IsEqualTo(Result.Stale);
        _ = await Assert.That(Plan(released, merge, left, right, [local], out _)).IsEqualTo(Result.Stale);
        _ = await Assert.That(Plan(released, merge, left, right, [fresh with { Right = Right.Id }], out _)).IsEqualTo(Result.Stale);
        _ = await Assert.That(Plan(released, merge, left, right, [fresh with { AgeMilliseconds = 20_001 }], out _)).IsEqualTo(Result.Stale);
        _ = await Assert.That(Plan(released, merge, left, right with { Pressure = 4_000 }, [fresh], out _)).IsEqualTo(Result.NotCold);
        _ = await Assert.That(Plan(released, merge, left, right with { SinceChangeMilliseconds = 119_999 }, [fresh], out _)).IsEqualTo(Result.NotCold);
        _ = await Assert.That(Plan(released, merge, left, right, [fresh with { Headroom = false }], out _)).IsEqualTo(Result.Infeasible);
        _ = await Assert.That(Plan(released, merge, left, right, [fresh with { CompatibleHistory = false }], out _)).IsEqualTo(Result.Infeasible);
        _ = await Assert.That(Plan(released, merge, left with { Configuration = 2 }, right with { Configuration = 2 }, [fresh], out _)).IsEqualTo(Result.Unavailable);
        _ = await Assert.That(released.Ranges!.Routes[1]).IsEqualTo(moved);
        _ = await Assert.That(Plan(released, merge, left, right, [fresh], out var proposal)).IsEqualTo(Result.Merge);
        var combined = proposal!.Change!;
        _ = await Assert.That(combined.Parents.AsSpan().SequenceEqual([Left, moved])).IsTrue();
        _ = await Assert.That(combined.Successors[0]).IsEqualTo(Left with { Id = merge.Successor, End = Right.End, Epoch = 10 });
        _ = await Assert.That(Apply(released, proposal).Ranges!.Metadata.Decisions.Length).IsEqualTo(2);
    }

    /// <summary>Reject poor samples, transient overload, uncovered cost and a copy that cannot converge.</summary>
    [Test]
    public async Task RequiresMeasuredBenefitAndFeasibleTransfer()
    {
        var state = Create(Left, Right);
        var left = Cold(Left);
        var right = Cold(Right);
        foreach (var bad in new[]
        {
            left with { AgeMilliseconds = 20_001 }, left with { AgeMilliseconds = -1 },
            left with { Revision = 12 }, left with { Route = Left with { Epoch = 4 } },
        })
            _ = await Assert.That(Plan(state, Input, bad, right, [ToLeft], out _)).IsEqualTo(Result.Stale);
        foreach (var warm in new[] { right with { ColdWindows = 11 }, right with { Complete = false }, right with { Pressure = 4_000 } })
            _ = await Assert.That(Plan(state, Input, left, warm, [ToLeft], out _)).IsEqualTo(Result.NotCold);
        foreach (var bad in new[]
        {
            ToLeft with { ReclaimedBytes = 0 }, ToLeft with { Settled = 3_101 }, ToLeft with { Peak = 8_000 },
            ToLeft with { Cost = ToLeft.Cost with { ReplicatedBytes = 10_001 } },
            ToLeft with { Cost = ToLeft.Cost with { SpareBytesPerSecond = 10_999 } },
            ToLeft with { Cost = ToLeft.Cost with { MutationBytesPerSecond = 11_000 } },
            ToLeft with { Cost = ToLeft.Cost with { CatchUpMilliseconds = 101 } },
        })
        {
            _ = await Assert.That(Plan(state, Input, left, right, [bad], out var command)).IsEqualTo(Result.Infeasible);
            _ = await Assert.That(command).IsNull();
        }

        var huge = Input with { TransferBudgetBytes = long.MaxValue, TransferBudgetMilliseconds = long.MaxValue };
        var slow = ToLeft with { Cost = new(long.MaxValue, 1, 0, 0) };
        _ = await Assert.That(Plan(state, huge, left, right, [slow], out _)).IsEqualTo(Result.Infeasible);
        _ = await Assert.That(Plan(state, Input, right, left, [ToLeft], out _)).IsEqualTo(Result.Invalid);
        var paused = state.Ranges! with { Metadata = state.Ranges!.Metadata with { Policy = state.Ranges.Metadata.Policy with { Paused = true } } };
        _ = await Assert.That(Plan(state with { Ranges = paused }, Input, left, right, [ToLeft], out _)).IsEqualTo(Result.Paused);
    }

    /// <summary>Prefer the lower settled pressure, then the cheaper eligible destination regardless of candidate order.</summary>
    [Test]
    public async Task DeterministicDirectionAndStaleReservation()
    {
        var state = Create(Left, Right);
        var toRight = ToLeft with { Owner = B, Cost = ToLeft.Cost with { ReplicatedBytes = 9_000 } };
        foreach (var choices in new[] { new[] { ToLeft, toRight }, new[] { toRight, ToLeft } })
        {
            _ = await Assert.That(Plan(state, Input, Cold(Left), Cold(Right), choices, out var selected)).IsEqualTo(Result.Colocate);
            _ = await Assert.That(selected!.Change!.Parents[0]).IsEqualTo(Left);
            _ = await Assert.That(selected.Change.Successors[0].Owner).IsEqualTo(B);
        }

        var cheaperPressure = ToLeft with { Settled = 3_000 };
        _ = await Assert.That(Plan(state, Input, Cold(Left), Cold(Right), [toRight, cheaperPressure], out var command)).IsEqualTo(Result.Colocate);
        _ = await Assert.That(command!.Change!.Parents[0]).IsEqualTo(Right);
        var reserved = Apply(state, command);
        var aborted = Apply(reserved, new(RangeCatalogAction.Abort, 14, command.Change));
        var released = Apply(aborted, new(RangeCatalogAction.Release, 15, command.Change, Decision: 15, Cleanup: new(102, 4)));
        _ = await Assert.That(RangeDecisionLedger.Apply(released, command, 17, 3).Revision).IsEqualTo(16UL);
        _ = await Assert.That(released.Ranges!.Routes.AsSpan().SequenceEqual([Left, Right])).IsTrue();
        var replacement = Input with { Revision = 16, Attempt = Id(22), Successor = Id(23) };
        _ = await Assert.That(Plan(released, replacement, Cold(Left, 16), Cold(Right, 16),
            [ToLeft with { Revision = 16 }], out var retry)).IsEqualTo(Result.Colocate);
        _ = await Assert.That(retry!.Change!.IsTransfer).IsTrue();
    }

    private static Observation Cold(RangeRoute route, ulong revision = 13) => new(route, 1, revision, 20_000, true, 12, 120_000, 0);

    private static CatalogCheckpoint Apply(CatalogCheckpoint state, RangeCatalogCommand command)
    {
        var next = RangeDecisionLedger.Apply(state, command, state.Revision + 1, 3);
        if (next.Revision != state.Revision + 1)
            throw new InvalidDataException("A valid proposal failed to advance the ledger.");
        var recovered = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
        state.ValidateSuccessor(recovered);
        return recovered;
    }

    private static CatalogCheckpoint Create(RangeRoute left, RangeRoute right)
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Input.Cluster, [Node("a", 30), Node("b", 31), Node("c", 32)]);
        var membership = new CatalogMembership(Input.Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, rangeFormat: true);
        var groups = new CatalogGroupDirectory([Placement(A, 2), Placement(B, 4)], membership, Input.Revision);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], []);
        return new CatalogCheckpoint(Input.Cluster, Input.Revision, null, membership)
        {
            Groups = groups,
            Ranges = new RangeCatalogState(8, [left, right], metadata),
        };

        static CatalogGroupPlacement Placement(Guid owner, ulong revision)
        {
            var plan = new CatalogGroupPlan(Id((int)revision + 40), owner, "a", ["a", "b", "c"]);
            return new(plan, revision, new CatalogGroupProof(owner, plan.OperationId, 2, 2, 1), revision + 1);
        }

        static CatalogNodeIdentity Node(string name, int incarnation) =>
            new(name, Id(incarnation), new Uri($"https://{name}.example:5100"), new Uri($"https://{name}.example:6100"), new Uri($"rediss://{name}.example:7100"));
    }

    private static Guid Id(int value) => new(value, 0, 0, new byte[8]);
}
