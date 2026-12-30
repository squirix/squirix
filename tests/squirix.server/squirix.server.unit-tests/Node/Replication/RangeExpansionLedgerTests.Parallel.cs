using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Replication.RangeExpansionSetup;

namespace Squirix.Server.UnitTests.Node.Replication;

public sealed partial class RangeExpansionLedgerTests
{
    /// <summary>The published left child remains available while the target cannot confirm publication.</summary>
    [Test]
    public async Task RetainedChildServesBeforeRetire()
    {
        var state = ParallelPlan();
        var command = Combined(state);
        var change = command.Change!;
        var reserved = Apply(state, command);
        var published = Publish(reserved, change);
        var id = RangeHandoffProof.Identity(state.ClusterId, change);
        var barrier = RangeHandoffProof.Find(published, id)!.Barrier!.Value;
        var freeze = new RangeTransferRecord(id, barrier, RangeTransferStep.Freeze, barrier, 0, ReplicaTargetStageDigest.Empty);
        var image = new RangeGroupImage(
            id.Cluster, id.Parent.Owner, id.SourceConfiguration, barrier, [id.Parent], [new RangeRejectionFloor(id.Parent.Start, id.Parent.End, -1)], [], [freeze.Encode()])
        {
            Quota = RangeImageOwnership.QuotaFor(published, id.Parent.Owner),
        };
        var source = new RangeServingPrefix(RangeGroupImage.Unpack(image.Pack()));
        var left = DynamicTopologyProbe.FindRangeKey("left", id.Parent.Start, id.Start)!;
        var right = DynamicTopologyProbe.FindRangeKey("right", id.Start, id.End)!;
        _ = await Assert.That(NativeRangeAuthority.TryResolve(published, "default", left, out var owner)).IsTrue();
        var direct = owner.Hint(id.Cluster, barrier.Term);
        _ = await Assert.That(NativeRangeAuthority.Matches(published, "default", left, in direct)).IsTrue();
        _ = await Assert.That(RangeHandoffProgress.Next(published, id, freeze, null, null)).IsEqualTo(RangeHandoffProgress.Action.Wait);
        _ = await Assert.That(source.Covers(id.Cluster, barrier, image.Configuration, "default", left, direct, reserved)).IsFalse();
        _ = await Assert.That(source.Covers(id.Cluster, barrier, image.Configuration, "default", left, direct, published)).IsTrue();
        _ = await Assert.That(source.Covers(id.Cluster, barrier, image.Configuration, "default", right, direct, published)).IsFalse();
        _ = await Assert.That(source.Covers(id.Cluster, barrier.Index, image.Configuration, barrier.Term, "default", right)).IsFalse();
        var stale = direct with { Epoch = id.Parent.Epoch };
        _ = await Assert.That(source.Covers(id.Cluster, barrier, image.Configuration, "default", left, stale, published)).IsFalse();
        var unsealed = new RangeServingPrefix(image with { History = [] });
        _ = await Assert.That(unsealed.Covers(id.Cluster, barrier, image.Configuration, "default", left, direct, published)).IsFalse();
    }

    /// <summary>A replacement coordinator may finish the second source first, but completion requires both release proofs.</summary>
    [Test]
    public async Task ReversePublicationRequiresEveryRelease()
    {
        var state = ParallelPlan();
        var original = state.Ranges!.Routes;
        var first = Combined(state);
        state = Apply(state, first);
        Reject(state, first with { ExpectedRevision = state.Revision });
        Reject(state, Expansion(state).Split(state)!);
        var second = Combined(state);
        state = Apply(state, second);
        _ = await Assert.That(Expansion(state).Split(state)).IsNull();
        _ = await Assert.That(RangeHandoffWorker.Pending(state).Count).IsEqualTo(2);
        state = Publish(state, second.Change!);
        _ = await Assert.That(state.Ranges!.Routes[0]).IsEqualTo(original[0]);
        _ = await Assert.That(state.Ranges.Routes[2]).IsEqualTo(second.Change!.Destination);
        state = Publish(state, first.Change!);
        state = Release(state, second.Change);
        var pending = RangeHandoffWorker.Pending(state);
        _ = await Assert.That(pending.Count).IsEqualTo(1);
        _ = await Assert.That(pending[0].Identity.Attempt).IsEqualTo(first.Change!.Attempt);

        var third = Combined(state);
        state = Publish(Apply(state, third), third.Change!);
        state = Release(state, third.Change!);
        _ = await Assert.That(Expansion(state).Completed).IsEqualTo(0UL);
        var metadata = state.Ranges!.Metadata;
        History.RejectCheckpoint(state, metadata with { Expansion = Expansion(state) with { Completed = state.Revision } });
        state = Release(state, first.Change);
        _ = await Assert.That(Expansion(state).Completed).IsEqualTo(state.Revision);
        _ = await Assert.That(RangeHandoffWorker.Pending(state).Count).IsEqualTo(0);
        _ = await Assert.That(state.Ranges!.Routes.Length).IsEqualTo(6);
        await History.VerifyClearAsync(state, true);
    }

    /// <summary>An export failure on one source survives an unrelated success and policy reduction drains existing reservations.</summary>
    [Test]
    public async Task NeighborReleaseDoesNotResetRetry()
    {
        var state = ParallelPlan();
        var first = Combined(state);
        state = Apply(state, first);
        var second = Combined(state);
        state = Apply(state, second);
        var policy = state.Ranges!.Metadata.Policy with { Concurrency = 1 };
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Policy, state.Revision, Policy: policy));
        state = Apply(state, new RangeCatalogCommand(RangeCatalogAction.Abort, state.Revision, first.Change));
        state = Release(state, first.Change!);
        _ = await Assert.That(Expansion(state).Split(state)).IsNull();
        state = Release(Publish(state, second.Change!), second.Change!);
        var expansion = Expansion(state);
        _ = await Assert.That(expansion.ExportFailures(state.Ranges!.Metadata, first.Change!.Parents[0].Owner)).IsEqualTo(1);
        _ = await Assert.That(expansion.ExportFailures(state.Ranges.Metadata, second.Change!.Parents[0].Owner)).IsEqualTo(0);
        _ = await Assert.That(expansion.Split(state)!.Change!.Parents[0]).IsEqualTo(first.Change.Parents[0]);
    }

    private static CatalogCheckpoint Publish(CatalogCheckpoint state, RangeChange change)
    {
        var index = state.Revision * 10;
        var commit = new RangeCatalogCommand(
            RangeCatalogAction.Commit,
            state.Revision,
            change,
            new HandoffLogPosition(index, 4),
            new HandoffLogPosition(index + 1, 4),
            new string('a', 64));
        var committed = Apply(state, commit);
        var publish = new RangeCatalogCommand(
            RangeCatalogAction.Publish,
            committed.Revision,
            change,
            Decision: committed.Revision,
            Applied: new HandoffLogPosition(index + 2, 4));
        return Apply(committed, publish);
    }

    private static CatalogCheckpoint Release(CatalogCheckpoint state, RangeChange change)
    {
        var proof = RangeHandoffProof.Find(state, RangeHandoffProof.Identity(state.ClusterId, change))!;
        var release = new RangeCatalogCommand(
            RangeCatalogAction.Release,
            state.Revision,
            change,
            Decision: proof.Decision,
            Cleanup: new HandoffLogPosition(state.Revision * 10, 4));
        return Apply(state, release);
    }
}
