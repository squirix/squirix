using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Rebuilds a prior-term voter entry from the actual log during leader startup.</summary>
public sealed class ReplicaVotingTailTests
{
    private const string GroupId = "n1";

    /// <summary>A valid recovered control can commit through the new term without reserving a client outcome.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task RecoveredVotersWaitForCurrentTerm(CancellationToken cancellationToken)
    {
        using var dir = new TempDirectory("voter-recovered-tail");
        await SeedVotingTailAsync(dir, cancellationToken);
        await using var log = Create(dir);
        await log.OpenAsync(cancellationToken);
        var cache = new StubCache();
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, GroupId, "n1");
        var format = new ReplicaEntryPolicy(new Guid(27, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0));
        var factory = new ReplicaMutationFactory(cache, GroupId, 2, TimeProvider.System, NullLogger.Instance) { EntryPolicy = format };
        var pipeline = await AppendCurrentTermAsync(log, applier, factory, format, cancellationToken);
        var recovered = new ReplicaRecoveredTail(await log.GetUncommittedTailAsync(cancellationToken), 2, factory);
        var queue = new ReplicaPendingApplies(pipeline, log.Idempotency, static _ => { }, recovered);
        var voting = recovered.Mutations[0];

        _ = await Assert.That(queue.CommittableIndex(0, 1)).IsEqualTo(0UL);
        _ = await Assert.That(queue.CommittableIndex(0, 2)).IsEqualTo(2UL);
        _ = await Assert.That(log.Idempotency.Lookup(voting.OperationScope, voting.OperationId, voting.OperationFingerprint.Span, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That((await log.AdvanceCommitAsync(2, cancellationToken)).Success).IsTrue();
        await queue.ApplyThroughAsync(2);

        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(2UL);
        _ = await Assert.That([.. cache.Applied]).IsEmpty();
        _ = await Assert.That(log.Idempotency.Lookup(voting.OperationScope, voting.OperationId, voting.OperationFingerprint.Span, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That(queue.IsEmpty).IsTrue();
    }

    private static async Task<ReplicaGroupCommitPipeline> AppendCurrentTermAsync(
        FollowerLog log,
        ReplicaGroupApplier applier,
        ReplicaMutationFactory factory,
        ReplicaEntryPolicy format,
        CancellationToken cancellationToken)
    {
        var status = await log.GetStatusAsync(cancellationToken);
        var lagging = new ReplicaLaggingFollowers(GroupId, new ReplicaEligibility(3), new ReplicaRepairQueue(3), NullLogger.Instance);
        var pipeline = new ReplicaGroupCommitPipeline(applier, log, [], ("n1", 0), lagging, in status, 2) { EntryPolicy = format };
        await pipeline.AppendLocalAsync(new OneOrMany<PreparedReplicaMutation>(factory.PrepareLeaderTerm(2)), cancellationToken);
        return pipeline;
    }

    private static FollowerLog Create(string directory) => new(directory, GroupId, GroupComposition.Create(GroupId), NullLogger<FollowerLog>.Instance, TimeProvider.System);

    private static async Task SeedVotingTailAsync(string directory, CancellationToken cancellationToken)
    {
        await using var log = Create(directory);
        await log.OpenSeededAsync(cancellationToken);
        var voting = ReplicaVotingConfiguration.Stable(3);
        var record = new ReplicaVotingRecord(1, 1, ["n1", "n2", "n3"], in voting);
        var payload = new byte[ReplicaVotingRecordCodec.Measure(record)];
        ReplicaVotingRecordCodec.Write(record, payload);
        var append = new FollowerLogAppendRequest("n1", 1, 0, 0, 0, new[] { new FollowerLogEntry(1, 1, payload) });
        _ = await Assert.That((await log.AppendAsync(append, cancellationToken)).Success).IsTrue();
    }
}
