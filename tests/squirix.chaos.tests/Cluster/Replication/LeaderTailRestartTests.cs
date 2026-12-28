using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Hosting;
using Squirix.Testing.ServerHosting.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using TUnit.Core.Enums;

namespace Squirix.ChaosTests.Cluster.Replication;

/// <summary>An RF=3 group owner recovers its uncommitted tail and the outcomes of its committed entries after a restart.</summary>
[ExecutionPriority(Priority.High)]
public sealed class LeaderTailRestartTests : NodeIntegrationTestBase
{
    private const string CacheName = "leader-tail";
    private const string TailCacheName = "leader-tail-pending";

    /// <summary>Bounds replica verification at initial startup and after restart.</summary>
    private static readonly TimeSpan VerificationBound = TimeSpan.FromSeconds(30);

    /// <summary>
    /// A retry of a conditional add committed before the owner restarted replays its outcome: the restarted owner rebuilds the outcomes
    /// of its committed entries from the group log instead of running the add again and reporting the key it added as already present.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task CommittedOutcomeReplaysAfterRestart(CancellationToken cancellationToken)
    {
        const string scope = "leader-outcome-retry";
        var operationId = Guid.NewGuid().ToString("N");
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", Options(scope, true), cancellationToken);
        var owner = cluster["node-a"];
        var key = owner.FindKeyOwnedBy(TailCacheName, "node-a");
        await VerifyAsync(owner, cancellationToken);
        var added = await owner.GetCache<StoredValue>(TailCacheName).TryAddEntryAsync(operationId, new CacheKey(TailCacheName, key), TailEntry(), cancellationToken);
        await ReplicaGroupFollowers.AwaitCaughtUpAsync(owner, "node-a", [("node-b", cluster["node-b"]), ("node-c", cluster["node-c"])], cancellationToken);

        // As the maintenance pass does: the durable applied index reaches the commit, so the log releases the payload of the add.
        await ReplicaNodeCommitters.OwnCommitter(owner).FlushAppliedAsync(owner.GetRequiredService<IJournalCoordinator>(), cancellationToken);
        var flushed = await OwnerStatusAsync(owner, cancellationToken);
        _ = await Assert.That(flushed.LastAppliedIndex).IsEqualTo(flushed.CommitIndex);

        await cluster.StopNodeAsync("node-a");
        var restarted = await cluster.StartNodeAsync("node-a", Options(scope, false), cancellationToken);
        await VerifyAsync(restarted, cancellationToken);
        var before = await OwnerStatusAsync(restarted, cancellationToken);
        var retried = await restarted.GetCache<StoredValue>(TailCacheName).TryAddEntryAsync(operationId, new CacheKey(TailCacheName, key), TailEntry(), cancellationToken);
        var after = await OwnerStatusAsync(restarted, cancellationToken);

        _ = await Assert.That(added).IsTrue();
        _ = await Assert.That(retried).IsTrue();
        _ = await Assert.That(after.LastLogIndex).IsEqualTo(before.LastLogIndex);
    }

    /// <summary>
    /// The uncommitted write is committed and applied after the owner restarts next to followers that never received it, and the
    /// group accepts new writes again without being wiped.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task LeaderTailCommitsAfterRestart(CancellationToken cancellationToken)
    {
        const string scope = "leader-tail-commit";
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", Options(scope, true), cancellationToken);
        var (owner, key) = await CrashWithTailAsync(cluster, scope, Guid.NewGuid().ToString("N"), cancellationToken);
        var cache = owner.GetCache<StoredValue>(TailCacheName);

        await VerifyAsync(owner, cancellationToken);
        var recovered = await cache.GetValueAsync(new CacheKey(TailCacheName, key), cancellationToken);
        await cache.SetEntryAsync(
            Guid.NewGuid().ToString("N"),
            new CacheKey(TailCacheName, key),
            new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("after"), Version = 2 },
            cancellationToken);

        _ = await Assert.That(recovered.Found).IsTrue();
        _ = await Assert.That(StoredValueProbe.Text(recovered.Value)).IsEqualTo("tail");
        var status = await OwnerStatusAsync(owner, cancellationToken);
        _ = await Assert.That((status.LastLogIndex, status.CommitIndex)).IsEqualTo((3UL, 3UL));
    }

    /// <summary>A retry of the uncommitted write after the restart replays its outcome instead of appending it a second time.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task RestartTailNotDuplicatedOnRetry(CancellationToken cancellationToken)
    {
        const string scope = "leader-tail-retry";
        var operationId = Guid.NewGuid().ToString("N");
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", Options(scope, true), cancellationToken);
        var (owner, key) = await CrashWithTailAsync(cluster, scope, operationId, cancellationToken);

        await VerifyAsync(owner, cancellationToken);

        // Through the whole pipeline: admission sees the key present and hands the add to the committer, which replays the outcome.
        var added = await owner.GetCache<StoredValue>(TailCacheName).TryAddEntryAsync(operationId, new CacheKey(TailCacheName, key), TailEntry(), cancellationToken);

        _ = await Assert.That(added).IsTrue();
        var status = await OwnerStatusAsync(owner, cancellationToken);
        _ = await Assert.That((status.LastLogIndex, status.CommitIndex)).IsEqualTo((2UL, 2UL));
    }

    /// <summary>
    /// A retry that reaches the restarted owner before anything started its committer still replays the recorded outcome: until the
    /// outcomes of the log are rebuilt, admission hands the retry to the committer, which rebuilds them first, instead of answering from
    /// the present key.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Explicit]
    [Property(ChaosSuite.TraitName, ChaosSuite.TraitValue)]
    public async Task RetryBeforeFirstStartReplaysOutcome(CancellationToken cancellationToken)
    {
        const string scope = "leader-outcome-early-retry";
        var operationId = Guid.NewGuid().ToString("N");
        await using var cluster = await StartClusterAsync("node-a", "node-b", "node-c", Options(scope, true), cancellationToken);
        var owner = cluster["node-a"];
        var key = owner.FindKeyOwnedBy(TailCacheName, "node-a");
        await VerifyAsync(owner, cancellationToken);
        var added = await owner.GetCache<StoredValue>(TailCacheName).TryAddEntryAsync(operationId, new CacheKey(TailCacheName, key), TailEntry(), cancellationToken);
        await ReplicaGroupFollowers.AwaitCaughtUpAsync(owner, "node-a", [("node-b", cluster["node-b"]), ("node-c", cluster["node-c"])], cancellationToken);
        await ReplicaNodeCommitters.OwnCommitter(owner).FlushAppliedAsync(owner.GetRequiredService<IJournalCoordinator>(), cancellationToken);

        await cluster.StopNodeAsync("node-a");
        var restarted = await cluster.StartNodeAsync("node-a", Options(scope, false), cancellationToken);
        var before = await OwnerStatusAsync(restarted, cancellationToken);
        var retried = await restarted.GetCache<StoredValue>(TailCacheName).TryAddEntryAsync(operationId, new CacheKey(TailCacheName, key), TailEntry(), cancellationToken);
        var after = await OwnerStatusAsync(restarted, cancellationToken);

        _ = await Assert.That(added).IsTrue();
        _ = await Assert.That(retried).IsTrue();
        _ = await Assert.That(after.LastLogIndex).IsEqualTo(before.LastLogIndex);
    }

    /// <summary>
    /// Commits one write on node-a's group, stops both followers, lets a conditional add reach only node-a's durable log (its outcome
    /// is unknown after the commit budget), kills node-a, and restarts all three nodes on their data.
    /// </summary>
    /// <param name="cluster">The running RF=3 cluster.</param>
    /// <param name="scope">Persistence scope of the cluster.</param>
    /// <param name="operationId">Operation identifier of the uncommitted conditional add.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>The restarted owner and the key of the uncommitted conditional add.</returns>
    /// <exception cref="InvalidOperationException">The initial write failed after all replicas reported ready.</exception>
    private static async Task<(ITestNodeHost Owner, string Key)> CrashWithTailAsync(
        TestCluster<IntegrationStartOptions> cluster,
        string scope,
        string operationId,
        CancellationToken cancellationToken)
    {
        var owner = cluster["node-a"];
        var committedKey = owner.FindKeyOwnedBy(CacheName, "node-a");
        var tailKey = owner.FindKeyOwnedBy(TailCacheName, "node-a");
        var committed = owner.GetCache<StoredValue>(CacheName);

        // Starting all hosts does not await the owner's verification of the two later listeners.
        await VerifyAsync(owner, cancellationToken);
        try
        {
            await committed.SetEntryAsync(
                Guid.NewGuid().ToString("N"),
                new CacheKey(CacheName, committedKey),
                new NodeCacheEntry<StoredValue> { Value = StoredValue.FromText("committed"), Version = 1 },
                cancellationToken);
        }
        catch (Exception error) when (error is not OperationCanceledException)
        {
            throw new InvalidOperationException($"Initial write failed after AllReady. {DescribeReplicas(ReplicaNodeCommitters.OwnCommitter(owner))}", error);
        }

        // A commit returns once one follower holds the entry; a follower stopped before it received the entry stays behind after the
        // restart and can never be verified, so both followers must hold it first.
        await ReplicaGroupFollowers.AwaitCaughtUpAsync(owner, "node-a", [("node-b", cluster["node-b"]), ("node-c", cluster["node-c"])], cancellationToken);

        await cluster.StopNodeAsync("node-b");
        await cluster.StopNodeAsync("node-c");
        var pending = owner.GetCache<StoredValue>(TailCacheName).TryAddEntryAsync(operationId, new CacheKey(TailCacheName, tailKey), TailEntry(), cancellationToken);
        var unknown = await NodeAsyncAssert.ThrowsAsync<SquirixException, bool>(pending, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(unknown.Code).IsEqualTo(SquirixErrorCode.CommitOutcomeUnknown);

        await owner.AbruptShutdownAsync();
        await cluster.StopNodeAsync("node-a");
        _ = await cluster.StartNodeAsync("node-b", Options(scope, false), cancellationToken);
        _ = await cluster.StartNodeAsync("node-c", Options(scope, false), cancellationToken);
        var restarted = await cluster.StartNodeAsync("node-a", Options(scope, false), cancellationToken);
        return (restarted, tailKey);
    }

    private static string DescribeReplicas(ReplicaGroupCommitter committer)
    {
        var eligibility = committer.Registry.EligibilityFor(committer.GroupId);
        var (members, _) = committer.Probe.BuildMembership(committer.RunningPipeline?.Term ?? 1UL);
        var states = new string[eligibility.ReplicaCount];
        for (var slot = 0; slot < states.Length; slot++)
        {
            var (state, progress) = eligibility.ReadSlot(slot);
            states[slot] = $"{members[slot]}={state} match={progress.MatchIndex} commit={progress.CommitIndex} term={progress.LastTerm}";
        }

        return $"Group={committer.GroupId} ownerSlot={committer.Probe.LeaderReplicaIndex} replicas=[{string.Join(", ", states)}]";
    }

    private static IntegrationStartOptions Options(string scope, bool clean) => new() { ReplicaCount = 3, UsePersistence = true, CleanTestDir = clean, ExtraScope = scope };

    private static async Task<FollowerLogStatus> OwnerStatusAsync(ITestNodeHost owner, CancellationToken cancellationToken)
    {
        _ = owner.GetRequiredService<ReplicaGroupRegistry>().TryGetLog("node-a", out var log);
        return await log!.GetStatusAsync(cancellationToken);
    }

    private static NodeCacheEntry<StoredValue> TailEntry() => new() { Value = StoredValue.FromText("tail"), Version = 1 };

    /// <summary>Verifies the owner's replica slots until every slot counts toward the write quorum.</summary>
    /// <param name="owner">The group owner.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    /// <exception cref="TimeoutException">The group did not verify every replica within the verification bound.</exception>
    private static async Task VerifyAsync(ITestNodeHost owner, CancellationToken cancellationToken)
    {
        using var deadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        deadline.CancelAfter(VerificationBound);
        var committer = ReplicaNodeCommitters.OwnCommitter(owner);
        ReplicaVerification? last = null;
        try
        {
            while ((last = await committer.VerifyReplicasAsync(deadline.Token)) != ReplicaVerification.AllReady)
                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token);
        }
        catch (OperationCanceledException error) when (deadline.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            throw new TimeoutException($"Replica verification timed out. Last completed probe={last?.ToString() ?? "none"}. {DescribeReplicas(committer)}", error);
        }
    }
}
