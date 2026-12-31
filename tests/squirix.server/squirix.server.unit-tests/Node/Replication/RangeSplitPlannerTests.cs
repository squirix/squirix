using System;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.ClusterRuntime.Dynamic.RangeSplitPlanner;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Weighted geometry proposals have no authority until accepted by the exact catalog revision.</summary>
public sealed class RangeSplitPlannerTests
{
    private static readonly RangeRoute Parent = new(Id(2), 0, RangeBoundaryCodec.EndOfSpace, Id(3), 1);
    private static readonly Request Input = new(Id(1), 13, Parent, 1, Id(4), Id(5), Id(6), Id(7), 20_000, 100);
    private static readonly Sample[] Edges = [new(0, 1), new(1, 1), new(ulong.MaxValue - 1, 1), new(ulong.MaxValue, 1)];

    /// <summary>Both ends of the hash space and a maximum signed weight sum are representable without wrapping.</summary>
    [Test]
    public async Task ExtremeHashesAndFullWeightDomain()
    {
        var state = Create(Parent);
        _ = await Assert.That(Plan(state, in Input, Edges, out var split)).IsEqualTo(Result.Planned);
        _ = await Assert.That(split!.Successors[0].Start).IsEqualTo(0UL);
        _ = await Assert.That(split.Successors[0].End).IsEqualTo(ulong.MaxValue - 1);
        _ = await Assert.That(split.Successors[1].Start).IsEqualTo(ulong.MaxValue - 1);
        _ = await Assert.That(split.Successors[1].End).IsEqualTo(RangeBoundaryCodec.EndOfSpace);
        const long half = long.MaxValue / 2;
        Sample[] maximum = [new(0, half - 1), new(1, 1), new(1UL << 63, half), new(ulong.MaxValue, 1)];
        _ = await Assert.That(Plan(state, in Input, maximum, out var full)).IsEqualTo(Result.Planned);
        _ = await Assert.That(full!.Successors[1].Start).IsEqualTo(1UL << 63);
        var high = Parent with { Start = ulong.MaxValue - 3 };
        var low = Parent with { Id = Id(33), End = high.Start };
        Sample[] tail = [new(high.Start, 2), new(high.Start + 1, 1), new(high.Start + 2, 1), new(ulong.MaxValue, 2)];
        _ = await Assert.That(Plan(Create(low, high), Input with { Parent = high }, tail, out var last)).IsEqualTo(Result.Planned);
        _ = await Assert.That(last!.Successors[1].Start).IsEqualTo(ulong.MaxValue - 1);
        _ = await Assert.That(Plan(Create(low, high), Input with { Parent = low }, tail, out _)).IsEqualTo(Result.InvalidSample);
    }

    /// <summary>Hash equality is indivisible. The selection objective is weight, not the number of bins.</summary>
    [Test]
    public async Task HonorsSkewAndMinimumChildPopulation()
    {
        var state = Create(Parent);
        Sample[] hot = [new(0, 29), new(1, 21), new(2, 20), new(3, 10), new(4, 10), new(5, 10)];
        _ = await Assert.That(Plan(state, in Input, hot, out var split)).IsEqualTo(Result.Planned);
        _ = await Assert.That(split!.Successors[1].Start).IsEqualTo(2UL);
        await RefusedAsync([new Sample(5, 1), new Sample(5, 1)], Result.Indivisible);
        await RefusedAsync([new Sample(0, 1), new Sample(1, 1), new Sample(1, 1), new Sample(2, 1)], Result.InsufficientHashes);
        await RefusedAsync([new Sample(0, 51), new Sample(1, 15), new Sample(2, 19), new Sample(3, 15)], Result.Indivisible);
        await RefusedAsync([new Sample(0, 30), new Sample(1, 15), new Sample(0, 21), new Sample(2, 19), new Sample(3, 15)], Result.Indivisible);
        await RefusedAsync([], Result.InsufficientSamples);
        await RefusedAsync([new Sample(0, 0)], Result.InvalidSample);
        await RefusedAsync([new Sample(0, -1)], Result.InvalidSample);
        await RefusedAsync(new Sample[257], Result.InvalidSample);
        await RefusedAsync([new Sample(0, long.MaxValue), new Sample(0, 1)], Result.Overflow);
        await RefusedAsync([new Sample(0, long.MaxValue), new Sample(1, 1)], Result.Overflow);
        return;

        async Task RefusedAsync(Sample[] values, Result reason)
        {
            _ = await Assert.That(Plan(state, in Input, values, out var change)).IsEqualTo(reason);
            _ = await Assert.That(change).IsNull();
        }
    }

    /// <summary>Old samples, obsolete placement, conflicting identities and exhausted generations never produce an intent.</summary>
    [Test]
    public async Task RejectsStaleInputsAndIdentityReuse()
    {
        var state = Create(Parent);
        await RefusedAsync(Input with { Cluster = Id(11) }, Result.Stale);
        await RefusedAsync(Input with { Revision = 12 }, Result.Stale);
        await RefusedAsync(Input with { AgeMilliseconds = 20_001 }, Result.Stale);
        await RefusedAsync(Input with { AgeMilliseconds = -1 }, Result.Stale);
        await RefusedAsync(Input with { CompletedRequests = 99 }, Result.InsufficientSamples);
        await RefusedAsync(Input with { Parent = Parent with { Epoch = 2 } }, Result.Stale);
        await RefusedAsync(Input with { Configuration = 2 }, Result.Unavailable);
        await RefusedAsync(Input with { Left = Parent.Id }, Result.InvalidIdentity);
        await RefusedAsync(Input with { Left = Input.Right }, Result.InvalidIdentity);
        await RefusedAsync(Input with { Attempt = Guid.Empty }, Result.InvalidIdentity);
        var exhausted = Parent with { Epoch = ulong.MaxValue };
        _ = await Assert.That(Plan(Create(exhausted), Input with { Parent = exhausted }, Edges, out _)).IsEqualTo(Result.Overflow);
        _ = await Assert.That(Plan(state with { Revision = ulong.MaxValue }, Input with { Revision = ulong.MaxValue }, Edges, out _)).IsEqualTo(Result.Overflow);
        return;

        async Task RefusedAsync(Request request, Result reason)
        {
            _ = await Assert.That(Plan(state, in request, Edges, out var change)).IsEqualTo(reason);
            _ = await Assert.That(change).IsNull();
        }
    }

    /// <summary>Permutations and repeated hash bins produce one immutable split. Both children keep the original owner.</summary>
    [Test]
    public async Task WeightedBoundarySurvivesReplay()
    {
        var state = Create(Parent);
        Sample[] samples = [new(0, 10), new(1, 10), new(2, 20), new(3, 5), new(3, 15), new(4, 20), new(5, 20)];
        var expected = new RangeChange(
            Input.PlanId,
            Input.Attempt,
            1,
            1,
            [Parent],
            [Parent with { Id = Input.Left, End = 3, Epoch = 2 }, Parent with { Id = Input.Right, Start = 3, Epoch = 2 }]);
        for (var i = 0; i < samples.Length; i++)
        {
            _ = await Assert.That(Plan(state, in Input, samples, out var change)).IsEqualTo(Result.Planned);
            _ = await Assert.That(expected.SameAs(change!)).IsTrue();
            Array.Reverse(samples, i, samples.Length - i);
        }

        var reserve = new RangeCatalogCommand(RangeCatalogAction.Reserve, state.Revision, expected);
        var next = RangeDecisionLedger.Apply(state, reserve, 14, 3);
        _ = await Assert.That(next.Revision).IsEqualTo(14UL);
        var restored = CatalogCheckpointStore.DecodeRange(CatalogCheckpointStore.Pack(next));
        state.ValidateSuccessor(restored);
        _ = await Assert.That(restored.Ranges!.Routes[0]).IsEqualTo(Parent);
        _ = await Assert.That(restored.Ranges.Metadata.Decisions[0].Change.SameAs(expected)).IsTrue();
        var competing = Input with { Revision = 14, PlanId = Id(22), Attempt = Id(23), Left = Id(24), Right = Id(25) };
        _ = await Assert.That(Plan(restored, in competing, samples, out var blocked)).IsEqualTo(Result.Unavailable);
        _ = await Assert.That(blocked).IsNull();
        _ = await Assert.That(RangeDecisionLedger.Apply(restored, reserve, 15, 3).Revision).IsEqualTo(14UL);
        var abort = RangeDecisionLedger.Apply(restored, new RangeCatalogCommand(RangeCatalogAction.Abort, 14, expected), 15, 3);
        var released = RangeDecisionLedger.Apply(
            abort,
            new RangeCatalogCommand(RangeCatalogAction.Release, 15, expected, Decision: 15, Cleanup: new HandoffLogPosition(4, 3)),
            16,
            3);
        var fresh = competing with { Revision = 16 };
        _ = await Assert.That(Plan(released, fresh with { Left = Input.Left }, samples, out _)).IsEqualTo(Result.Unavailable);
        _ = await Assert.That(Plan(released, fresh with { Attempt = Input.Attempt }, samples, out _)).IsEqualTo(Result.Unavailable);
        _ = await Assert.That(Plan(released, in fresh, samples, out _)).IsEqualTo(Result.Planned);
    }

    private static CatalogCheckpoint Create(params ReadOnlySpan<RangeRoute> routes)
    {
        var manifest = new GenesisManifest(GenesisManifest.CurrentVersion, Input.Cluster, [Node("a", 30), Node("b", 31), Node("c", 32)]);
        var membership = new CatalogMembership(Input.Cluster, 1, CatalogMembership.Bootstrap(manifest, 1).Admissions, true);
        var plan = new CatalogGroupPlan(Id(8), Parent.Owner, "a", ["a", "b", "c"]);
        var placement = new CatalogGroupPlacement(plan, 2, new CatalogGroupProof(Parent.Owner, plan.OperationId, 2, 2, 1), 3);
        var groups = new CatalogGroupDirectory([placement], membership, Input.Revision);
        var metadata = new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, false, false, 4000, 8000, 1), [], [], []);
        return new CatalogCheckpoint(Input.Cluster, Input.Revision, membership)
        {
            Groups = groups,
            Ranges = new RangeCatalogState(8, [.. routes], metadata),
        };

        static CatalogNodeIdentity Node(string name, int incarnation)
        {
            return new CatalogNodeIdentity(
                name,
                Id(incarnation),
                new Uri($"https://{name}.example:5100"),
                new Uri($"https://{name}.example:6100"),
                new Uri($"rediss://{name}.example:7100"));
        }
    }

    private static Guid Id(int value) => new(value, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0);
}
