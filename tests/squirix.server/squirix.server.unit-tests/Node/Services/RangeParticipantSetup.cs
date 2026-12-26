using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Acorin;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.App;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Mocks;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Builds source and target state for range handoff tests.</summary>
internal static partial class RangeParticipantSetup
{
    internal static readonly Guid ClusterId = Guid.NewGuid();
    internal static readonly CatalogGroupPlan Source = new(Guid.NewGuid(), Guid.NewGuid(), "b", ["a", "b", "c"]);
    internal static readonly CatalogGroupPlan Target = new(Guid.NewGuid(), Guid.NewGuid(), "b", ["a", "b", "c"]);
    internal static readonly RangeRoute Parent = new(Guid.NewGuid(), 0, RangeBoundaryCodec.EndOfSpace, Source.GroupId, 1);
    internal static readonly RangeRoute Child = new(Guid.NewGuid(), 0, Parent.End, Target.GroupId, 2);
    internal static readonly RangeChange Change = new(Guid.NewGuid(), Guid.NewGuid(), 1, 1, [Parent], [Child]);
    internal static readonly RangeTransferIdentity Identity = RangeHandoffProof.Identity(ClusterId, Change);
    internal static readonly HandoffLogPosition Cut = new(2, 2);
    internal static readonly RangeTransferRecord Freeze = new(Identity, Cut, RangeTransferStep.Freeze, Cut, 0, ReplicaTargetStageDigest.Empty);

    internal static RangeTransferPayload UnusedPayload() => new(
        new NodeCache<SlotValue>(TimeProvider.System, null, (null, true)).RangeKeys(),
        ICacheRawReader<StoredValue>.Mock(MockBehavior.Strict).Object,
        IReplicaCacheMutations<StoredValue>.Mock(MockBehavior.Strict).Object);

    internal static CatalogCheckpoint Catalog(RangeDecision decision) => new(ClusterId, 10, null)
    {
        Ranges = new RangeCatalogState(
            5,
            [decision.Published == 0 ? Parent : Child],
            new RangeCatalogMetadata(new RangeCatalogPolicy(1, 1, true, false, 4000, 8000, 1), [], [], []) { Decisions = [decision] }),
    };

    internal static RangeGroupImage Image(CatalogGroupPlan plan) => new(
        ClusterId,
        plan.GroupId,
        1,
        new HandoffLogPosition(1, 1),
        plan == Source ? [Parent] : [],
        plan == Source ? [new RangeRejectionFloor(0, Parent.End, 4)] : [],
        [],
        [])
    {
        Grants = [new RangeGrantState("cache", 1, 20, 10, 10, 0, [])],
    };

    internal static async Task AppendAsync(IFollowerLog log, RangeTransferRecord record, CancellationToken token)
    {
        var index = record.Position.Index;
        var entry = new FollowerLogEntry(index, 2, record.Encode());
        var policy = new ReplicaEntryPolicy(ClusterId, true, 3);
        _ = await Assert.That(policy.IsWellFormed(log.GroupId, in entry)).IsTrue();
        _ = await Assert.That(policy.IsWellFormed(string.Equals(log.GroupId, Target.StorageId, StringComparison.Ordinal) ? Source.StorageId : Target.StorageId, in entry)).IsFalse();
        var request = new FollowerLogAppendRequest("b", 2, index - 1, index == 2 ? 1UL : 2UL, index - 1, new[] { entry });
        _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
        _ = await log.AdvanceCommitAsync(index, token);
    }

    internal static async Task<IFollowerLog> OpenAsync(ReplicaGroupRegistry registry, CatalogGroupPlan plan, CancellationToken token)
    {
        await registry.OpenAsync(token, true);
        await registry.AddCatalogGroupAsync(new CatalogGroupPlacement(plan, 2, null, 0), token);
        return registry.TryGetLog(plan.StorageId, out var log) ? log : throw new InvalidOperationException("Missing assigned group.");
    }

    internal static ReplicaGroupRegistry Registry(string root, int snapshotLimit = GroupSnapshotStore.DefaultMaxSnapshotBytes) =>
        new(
            root,
            [CatalogLogCommand.GroupId],
            3,
            ReadOnlyMemory<byte>.Of(9),
            1,
            NullLoggerFactory.Instance,
            new FollowerLogOptions { MaxSnapshotBytes = snapshotLimit, LocalNodeId = "a", TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            EntryPolicy = new ReplicaEntryPolicy(ClusterId, true, 3),
            ExplicitMetadataGenesis = true,
            ElectionClock = TimeProvider.System,
            QuorumReads = true,
        };

    internal static async Task SeedAsync(IFollowerLog log, CatalogGroupPlan plan, CancellationToken token)
    {
        _ = await log.AdvanceCommitAsync(1, token);
        _ = await log.AdvanceAppliedAsync(1, token);
        log.BindRangeCapture(ClusterId, _ => Image(plan).Pack());
        _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
    }
}
