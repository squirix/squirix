using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Node.Replication;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Replication;

/// <summary>Exercises the local registry with more independent voting groups than physical members.</summary>
public sealed class RangeGroupLogTests
{
    /// <summary>Distinct terms at the same index survive repeated assignment and reverse-order recovery.</summary>
    /// <param name="token">Test cancellation.</param>
    [Test]
    public async Task FourGroupsOnThreeVotersRetainIndependentHistories(CancellationToken token)
    {
        using var root = new TempDirectory("range-group-logs");
        await using (var registry = Registry(root))
        {
            await registry.OpenAsync(token, omitMetadata: true);
            for (int i = 0; i < 4; i++)
            {
                var plan = Plan(i);
                var log = await AttachAsync(registry, plan, token);
                var initial = await log.GetStatusAsync(token);
                _ = await Assert.That(initial.LastLogIndex).IsEqualTo(1UL);
                _ = await log.AdvanceCommitAsync(1, token);
                ulong term = (ulong)i + 2;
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
        await reopened.OpenAsync(token, omitMetadata: true);
        for (int i = 3; i >= 0; i--)
        {
            var plan = Plan(i);
            var log = await AttachAsync(reopened, plan, token);
            var status = await log.GetStatusAsync(token);
            ulong term = (ulong)i + 2;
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
            await registry.OpenAsync(token, omitMetadata: true);
            var log = await AttachAsync(registry, plan, token);
            _ = await log.AdvanceCommitAsync(1, token);
        }

        await using var reopened = Registry(root);
        await reopened.OpenAsync(token, omitMetadata: true);
        var other = plan with { Voters = ["a", "b", "d"] };
        _ = await Assert.That(async () => await AttachAsync(reopened, other, token)).Throws<System.IO.InvalidDataException>();
        _ = await Assert.That(reopened.TryGetLog(plan.StorageId, out _)).IsFalse();
    }

    private static async Task<IFollowerLog> AttachAsync(ReplicaGroupRegistry registry, CatalogGroupPlan plan, CancellationToken token)
    {
        await registry.AddCatalogGroupAsync(new CatalogGroupPlacement(plan, 2, null, 0), token);
        return registry.TryGetLog(plan.StorageId, out var log) ? log : throw new InvalidOperationException("Assigned group missing.");
    }

    private static CatalogGroupPlan Plan(int i) => new(new Guid(11 + i, 0, 0, new byte[8]), new Guid(21 + i, 0, 0, new byte[8]),
        "b", ["a", "b", "c"]);

    private static ReplicaGroupRegistry Registry(string root) =>
        new(root, [CatalogLogCommand.GroupId], 3, ReadOnlyMemory<byte>.Of(9), 1, NullLoggerFactory.Instance,
            new FollowerLogOptions { LocalNodeId = "a", TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System })
        {
            ExplicitMetadataGenesis = true,
            ElectionClock = TimeProvider.System,
            QuorumReads = true,
        };
}
