using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Transport.Wire;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises the local registry with more independent voting groups than physical members.</summary>
public sealed class RangeGroupLogTests
{
    /// <summary>Only the first genesis voter campaigns early and it still needs a quorum.</summary>
    /// <param name="node">The local metadata voter.</param>
    /// <param name="token">Test cancellation.</param>
    [Test]
    [Arguments("a")]
    [Arguments("b")]
    [Arguments("c")]
    public async Task CatalogHeadStartDoesNotGrantAuthority(string node, CancellationToken token)
    {
        using var root = new TempDirectory("catalog-campaign");
        await using var registry = Registry(root, Guid.NewGuid(), node);
        await registry.OpenAsync(token);
        var state = registry.StateFor(CatalogLogCommand.GroupId);
        _ = await Assert.That(state.PreferredInitialLeader).IsEqualTo(string.Equals(node, "a", StringComparison.Ordinal) ? "a" : null);
        _ = await Assert.That(state.RestoreStartupPreference).IsFalse();
        _ = await Assert.That(state.ReadRoute().HasAuthority).IsFalse();
    }

    /// <summary>A range WAL retains its committed history until the complete participant image is available.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task CompactionRequiresExactParticipantPrefix(CancellationToken token)
    {
        using var root = new TempDirectory("range-wal");
        var cluster = Guid.NewGuid();
        var plan = Plan(0);
        var end = RangeBoundaryCodec.EndOfSpace;
        var route = new RangeRoute(Guid.NewGuid(), 0, end, plan.GroupId, 1);
        var image = new RangeGroupImage(
            cluster,
            plan.GroupId,
            1,
            new HandoffLogPosition(1, 1),
            [route],
            [new RangeRejectionFloor(0, 7, 42), new RangeRejectionFloor(7, end, 99)],
            [],
            []);
        await using (var registry = Registry(root, cluster))
        {
            await registry.OpenAsync(token, true);
            var log = await AttachAsync(registry, plan, token);
            _ = await log.AdvanceCommitAsync(1, token);
            _ = await log.AdvanceAppliedAsync(1, token);
            _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            log.BindRangeCapture(cluster, static _ => default);
            _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            log.BindRangeCapture(cluster, _ => (image with { Applied = new HandoffLogPosition(1, 2) }).Pack());
            _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            _ = await Assert.That(await log.ReadRangeImageAsync(token)).IsNull();
            log.BindRangeCapture(cluster, _ => image.Pack());
            _ = await Assert.That(await log.CompactThroughAsync(1, token)).IsEqualTo(GroupCompactionOutcome.Compacted);
        }

        await using var reopened = Registry(root, cluster);
        await reopened.OpenAsync(token, true);
        var restored = await (await AttachAsync(reopened, plan, token)).ReadRangeImageAsync(token);
        _ = await Assert.That(restored!.Floors.AsSpan().SequenceEqual(image.Floors)).IsTrue();
        _ = await Assert.That(restored.Owned.AsSpan().SequenceEqual(image.Owned)).IsTrue();
    }

    /// <summary>Distinct terms at the same index survive repeated assignment and reverse-order recovery.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task FourGroupsKeepIndependentHistories(CancellationToken token)
    {
        using var root = new TempDirectory("range-group-logs");
        await using (var registry = Registry(root))
        {
            await registry.OpenAsync(token, true);
            for (var i = 0; i < 4; i++)
            {
                var plan = Plan(i);
                var log = await AttachAsync(registry, plan, token);
                var initial = await log.GetStatusAsync(token);
                _ = await Assert.That(initial.LastLogIndex).IsEqualTo(1UL);
                _ = await log.AdvanceCommitAsync(1, token);
                var term = ulong.CreateChecked(i) + 2;
                var factory = new ReplicaMutationFactory(new StubCache(), plan.StorageId, term, TimeProvider.System, NullLogger.Instance);
                var entry = new FollowerLogEntry(2, term, factory.PrepareLeaderTerm(2).CanonicalPayload);
                var request = new FollowerLogAppendRequest(plan.PreferredLeader, term, 1, 1, 1, new[] { entry });
                _ = await Assert.That((await log.AppendAsync(request, token)).Success).IsTrue();
                _ = await Assert.That(await CatalogGroupReadiness.ObserveAsync(plan, log, term, token)).IsNull();
                _ = await log.AdvanceCommitAsync(2, token);
                _ = await Assert.That(ReferenceEquals(log, await AttachAsync(registry, plan, token))).IsTrue();
            }

            _ = await Assert.That(registry.GroupIds.Count).IsEqualTo(4);
        }

        await using var reopened = Registry(root);
        await reopened.OpenAsync(token, true);
        for (var i = 3; i >= 0; i--)
        {
            var plan = Plan(i);
            var log = await AttachAsync(reopened, plan, token);
            var status = await log.GetStatusAsync(token);
            var term = ulong.CreateChecked(i) + 2;
            _ = await Assert.That(status.LastLogIndex).IsEqualTo(2UL);
            _ = await Assert.That(status.CommitIndex).IsEqualTo(2UL);
            _ = await Assert.That(await log.GetTermAtAsync(2, token)).IsEqualTo(term);
            _ = await Assert.That(status.VotingConfiguration!.Members.AsSpan().SequenceEqual(["a", "b", "c"])).IsTrue();
            var proof = new CatalogGroupProof(plan.GroupId, plan.OperationId, term, 2, 1);
            _ = await Assert.That(await CatalogGroupReadiness.ObserveAsync(plan, log, term, token)).IsEqualTo(proof);
            _ = await Assert.That(await CatalogGroupReadiness.ObserveAsync(Plan((i + 1) % 4), log, term, token)).IsNull();
        }
    }

    /// <summary>A retained initial configuration cannot be adopted under different voters.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task ReopenRefusesForeignInitialVoters(CancellationToken token)
    {
        using var root = new TempDirectory("range-foreign-voters");
        var plan = Plan(0);
        await using (var registry = Registry(root))
        {
            await registry.OpenAsync(token, true);
            var log = await AttachAsync(registry, plan, token);
            _ = await log.AdvanceCommitAsync(1, token);
        }

        await using var reopened = Registry(root);
        await reopened.OpenAsync(token, true);
        var other = plan with { Voters = ["a", "b", "d"] };
        _ = await NodeAsyncAssert.ThrowsAsync<InvalidDataException>(AttachAsync(reopened, other, token), TimeSpan.FromSeconds(10), TimeProvider.System, token);
        _ = await Assert.That(reopened.TryGetLog(plan.StorageId, out _)).IsFalse();
    }

    private static async Task<IFollowerLog> AttachAsync(ReplicaGroupRegistry registry, CatalogGroupPlan plan, CancellationToken token)
    {
        await registry.AddCatalogGroupAsync(new CatalogGroupPlacement(plan, 2, null, 0), token);
        return registry.TryGetLog(plan.StorageId, out var log) ? log : throw new InvalidOperationException("Assigned group missing.");
    }

    private static CatalogGroupPlan Plan(int i) => new(new Guid(11 + i, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), new Guid(21 + i, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0), "b", ["a", "b", "c"]);

    private static ReplicaGroupRegistry Registry(string root, Guid? cluster = null, string node = "a") => new(
        root,
        [CatalogLogCommand.GroupId],
        3,
        ReadOnlyMemory<byte>.Of(9),
        1,
        NullLoggerFactory.Instance,
        new FollowerLogOptions { LocalNodeId = node, TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
    {
        EntryPolicy = cluster is { } identity ? new ReplicaEntryPolicy(identity, true, 3) : default,
        ExplicitMetadataGenesis = true,
        MetadataGenesisVoters = ["a", "b", "c"],
        ElectionClock = TimeProvider.System,
        QuorumReads = true,
    };
}
