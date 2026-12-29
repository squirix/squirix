using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using Squirix.Testing;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

/// <summary>Checks every durable prefix of a single committed append containing a declined conditional write.</summary>
public sealed class ReplicaAppliedPrefixTests : ServerUnitTestBase
{
    private const string Cache = "cache";
    private const string Candidate = "n1";
    private const string Group = "n2";

    /// <summary>A snapshot cannot skip pending work and promotion restores only the missing effects.</summary>
    /// <param name="replicas">Number of data voters, including the failed original owner.</param>
    /// <param name="prefix">Number of entries applied before the log reopens.</param>
    /// <param name="token">The test cancellation token.</param>
    [Test]
    [Arguments(3, 0)]
    [Arguments(3, 1)]
    [Arguments(3, 2)]
    [Arguments(3, 3)]
    [Arguments(5, 0)]
    [Arguments(5, 1)]
    [Arguments(5, 2)]
    [Arguments(5, 3)]
    public async Task PromotionCompletesOnlyMissingSuffix(int replicas, int prefix, CancellationToken token)
    {
        using var directory = new TempDirectory("applied-prefix");
        using var image = new TempDirectory("applied-prefix-restart");
        var run = await PrepareAsync(token);
        var cache = new StubCache();
        var clock = new FakeTimeProvider();
        var options = new FollowerLogOptions { TimeProvider = TimeProvider.System, ShutdownTimeProvider = TimeProvider.System, LocalNodeId = Candidate };
        await SeededLogs.SeedGroupsAsync(directory, [Group], token);
        await using (var registry = new ReplicaGroupRegistry(directory, [Group], replicas, Fingerprint, 1, NullLoggerFactory.Instance, options) { ElectionClock = clock })
        {
            await registry.OpenAsync(token);
            _ = registry.TryGetLog(Group, out var log);
            await PersistPrefixAsync(log!, cache, run, ulong.CreateChecked(prefix), token);

            // Recover only bytes visible while the WAL is still open. Shutdown cannot repair the captured image.
            CopyImage(directory, image, token);
        }

        // The cache stands in for the node journal restored at the durable applied index.
        await using var reopened = new ReplicaGroupRegistry(image, [Group], replicas, Fingerprint, 1, NullLoggerFactory.Instance, options)
        {
            QuorumReads = true,
            ElectionClock = clock,
            Election = new ElectionTimerOptions { JitterSeed = 11, MaxJitter = TimeSpan.Zero },
        };
        await reopened.OpenAsync(token);
        _ = reopened.TryGetLog(Group, out var recovered);
        var status = await recovered!.GetStatusAsync(token);
        _ = await Assert.That((status.LastAppliedIndex, status.CommitIndex)).IsEqualTo((ulong.CreateChecked(prefix), 3UL));
        var suffix = await recovered.GetCommittedEntriesAsync(status.LastAppliedIndex, run.Length, token);
        _ = await Assert.That(suffix.Count).IsEqualTo(run.Length - prefix);
        for (var i = 0; i < suffix.Count; i++)
            await SequenceAssert.EqualMemoryAsync(run[prefix + i].CanonicalPayload, suffix[i].Payload);

        await ElectAndReadAsync(reopened, recovered, cache, clock, token);
        _ = await Assert.That(StoredValueProbe.Text((await cache.GetEntryAsync(new CacheKey(Cache, "a"), token))?.Value)).IsEqualTo("first");
        await SequenceAssert.EqualAsync(["a", "b"], cache.Applied.ToArray(), StringComparer.Ordinal);
        foreach (var item in run)
        {
            var lookup = recovered.Idempotency.Lookup(item.OperationScope, item.OperationId, item.OperationFingerprint.Span, out var actual);
            _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
            _ = await Assert.That((actual.LogIndex, actual.Term)).IsEqualTo((item.LogIndex, item.Term));
            await SequenceAssert.EqualMemoryAsync(item.OutcomePayload, actual.OutcomePayload);
        }
    }

    /// <summary>A read that has quorum cannot expose even a visible value ahead of the applied watermark.</summary>
    /// <param name="token">Test cancellation token.</param>
    [Test]
    public async Task ReadWaitsForSuffixDuringSnapshot(CancellationToken token)
    {
        using var directory = new TempDirectory("snapshot-read");
        var time = new FakeTimeProvider();
        await using var registry = await QuorumReadTestKit.OpenAsync(directory, time, token);
        var cache = new StubCache();
        await using var leaders = QuorumReadTestKit.Lead(registry, new ScriptedGateway(), cache);
        var leader = await QuorumReadTestKit.AuthorizeAsync(registry, leaders, token);
        var reads = new ReplicatedCache(cache, leaders, true);
        await leader.CommitSetAsync(NewOperationId(), Cache, "a", Entry("first"), token);
        cache.OnApplied = static () => throw new IOException("paused before applied watermark");
        _ = await NodeAsyncAssert.ThrowsAsync<SquirixException>(
            leader.CommitSetAsync(NewOperationId(), Cache, "b", Entry("last"), token),
            TimeSpan.FromSeconds(3),
            TimeProvider.System,
            token);
        _ = await Assert.That(leader.ApplyProgress()).IsEqualTo(new ReplicaApplyProgress(2, 3));
        _ = await Assert.That(registry.TryGetLog(Group, out var log)).IsTrue();
        _ = await Assert.That(StoredValueProbe.Text((await cache.GetEntryAsync(new CacheKey(Cache, "b"), token))?.Value)).IsEqualTo("last");
        var pending = reads.GetEntryAsync(new CacheKey(Cache, "b"), token).AsTask();
        _ = await Assert.That((await log!.AdvanceAppliedAsync(leader.Applier.AppliedIndex, token)).Success).IsTrue();
        var snapshot = await log.CaptureSnapshotAsync(token);
        _ = await Assert.That(snapshot.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.Captured);
        _ = await Assert.That(snapshot.Snapshot.LastIncludedIndex).IsEqualTo(2UL);
        _ = await Assert.That(await log.CompactThroughAsync(3, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
        _ = await Assert.That(pending.IsCompleted).IsFalse();
        _ = await leader.RunningPipeline!.ConfirmReadIndexAsync(token);
        time.Advance(QuorumReadTestKit.ElectionTiming.ElectionTimeout + TimeSpan.FromMilliseconds(1));
        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException>(pending, TimeSpan.FromSeconds(3), TimeProvider.System, token);
        _ = await Assert.That((refused.StatusCode, refused.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.ReadIndexUnappliedDetail));
        cache.OnApplied = null;
        _ = await leader.TryApplyPendingAsync();
        var result = await reads.GetEntryAsync(new CacheKey(Cache, "b"), token);
        _ = await Assert.That(StoredValueProbe.Text(result?.Value)).IsEqualTo("last");
        _ = await Assert.That(leader.ApplyProgress()).IsEqualTo(new ReplicaApplyProgress(3, 3));
    }

    private static void CopyImage(string source, string image, CancellationToken token)
    {
        foreach (var path in Directory.EnumerateFiles(source, "*", SearchOption.AllDirectories))
        {
            var target = Path.Join(image, Path.GetRelativePath(source, path));
            _ = Directory.CreateDirectory(Path.GetDirectoryName(target)!);
            token.ThrowIfCancellationRequested();
            File.Copy(path, target);
        }
    }

    private static ReplicaGroupCommitter CreateLeader(
        ReplicaGroupRegistry registry,
        IReplicaGroupLocator locator,
        ScriptedGateway gateway,
        StubCache cache,
        ReplicaGroupApplier applier)
    {
        return new ReplicaGroupCommitter(
            registry,
            locator,
            gateway,
            cache,
            (Group, Candidate),
            new ReplicaTopologyStamp(Fingerprint, 1),
            NullLogger<ReplicaGroupCommitter>.Instance)
        {
            Clock = TimeProvider.System,
            ShutdownTimeProvider = TimeProvider.System,
            Recovery = ReplicaCommitterDoubles.RecoveryLifecycle.Recovered(),
            Applier = applier,
            Election = registry.StateFor(Group),
            BudgetTimeProvider = TimeProvider.System,
        };
    }

    private static async Task ElectAndReadAsync(ReplicaGroupRegistry registry, IFollowerLog log, StubCache cache, FakeTimeProvider clock, CancellationToken token)
    {
        var state = registry.StateFor(Group);
        state.ApplyBlock.Assess();
        string[] members = state.ReplicaCount == 3 ? [Group, "n3", Candidate] : [Group, "n3", "n4", "n5", Candidate];
        var locator = OwnerRouters.Locator(members);
        var gateway = new ScriptedGateway();
        gateway.Set(Group, FollowerMode.Down);
        var successor = new ReplicaGroupApplier(cache, NullLogger.Instance, Group, Candidate);
        await using var leadership = new ReplicaGroupCommitters(
            _ => CreateLeader(registry, locator, gateway, cache, successor),
            new ReplicaLeaderTable(registry, Candidate, locator),
            Candidate,
            LedGroupsTestKit.Owners(),
            TimeProvider.System);
        var reads = new ReplicatedCache(cache, leadership, true);
        var votes = new SurvivingVoters();
        var header = new ReplicaRpcHeader(Group, Fingerprint, 1, 0, string.Empty, Candidate);
        var driver = new ReplicaGroupElection(state, log, votes, leadership, members, in header);
        _ = await driver.StepAsync(token);
        clock.Advance(state.Options.ElectionTimeout);
        _ = await Assert.That((await driver.StepAsync(token)).Event).IsEqualTo(ElectionEvent.PreVoteLost);
        var early = reads.GetEntryAsync(new CacheKey(Cache, "b"), token);
        var refused = await NodeAsyncAssert.ThrowsAsync<ServerCallException, NodeCacheEntry<StoredValue>?>(early, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        _ = await Assert.That((refused.StatusCode, refused.Message)).IsEqualTo((FrameStatus.Unavailable, ServerOpContract.NoLeaderAuthorityDetail));

        votes.Available = true;
        clock.Advance(state.Options.ElectionTimeout);
        var elected = await driver.StepAsync(token);
        _ = await Assert.That((elected.Event, state.Term)).IsEqualTo((ElectionEvent.Authorized, 2UL));
        _ = await Assert.That(successor.AppliedIndex >= 3).IsTrue();
        var served = await reads.GetEntryAsync(new CacheKey(Cache, "b"), token);
        _ = await Assert.That(StoredValueProbe.Text(served?.Value)).IsEqualTo("last");
    }

    private static async Task PersistPrefixAsync(IFollowerLog log, StubCache cache, PreparedReplicaMutation[] run, ulong prefix, CancellationToken token)
    {
        var entries = Array.ConvertAll(run, static item => new FollowerLogEntry(item.LogIndex, item.Term, item.CanonicalPayload));
        var appended = await log.AppendAsync(new FollowerLogAppendRequest(Group, 1, 0, 0, 0, entries), token);
        _ = await Assert.That(appended.Success).IsTrue();
        _ = await log.AdvanceCommitAsync(3, token);
        _ = await ReplicaOutcomeRecovery.RestoreAsync(log, TimeProvider.System, token);
        var applier = new ReplicaGroupApplier(cache, NullLogger.Instance, Group, Candidate);
        await applier.CatchUpAsync(log, 0, prefix, token);
        _ = await Assert.That(applier.AppliedIndex).IsEqualTo(prefix);
        using var reader = CancellationTokenSource.CreateLinkedTokenSource(token);
        var wait = applier.WaitAppliedAsync(3, reader.Token);
        if (prefix > 0)
            _ = await Assert.That((await log.AdvanceAppliedAsync(prefix, token)).Success).IsTrue();

        var capture = await log.CaptureSnapshotAsync(token);
        _ = await Assert.That(wait.IsCompletedSuccessfully).IsEqualTo(prefix == 3);
        if (prefix < 3)
        {
            _ = await Assert.That(await log.CompactThroughAsync(3, token)).IsEqualTo(GroupCompactionOutcome.NotReady);
            _ = await Assert.That(wait.IsCompleted).IsFalse();
            await reader.CancelAsync();
            _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(wait, TimeSpan.FromSeconds(2), TimeProvider.System, token);
        }

        if (prefix == 0)
        {
            _ = await Assert.That(capture.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.NothingApplied);
            return;
        }

        _ = await Assert.That(capture.Outcome).IsEqualTo(GroupSnapshotCaptureOutcome.Captured);
        _ = await Assert.That((capture.Snapshot.LastIncludedIndex, capture.Snapshot.CommitIndex)).IsEqualTo((prefix, prefix));
        _ = await Assert.That(capture.Snapshot.CommittedOutcomes.Count).IsEqualTo(int.CreateChecked(prefix));
        var seen = new HashSet<ulong>();
        foreach (var receipt in capture.Snapshot.CommittedOutcomes)
        {
            _ = await Assert.That(receipt.LogIndex <= prefix).IsTrue();
            _ = await Assert.That(seen.Add(receipt.LogIndex)).IsTrue();
            var expected = run[int.CreateChecked(receipt.LogIndex) - 1];
            await SequenceAssert.EqualMemoryAsync(expected.OperationFingerprint, receipt.OperationFingerprint);
            _ = await Assert.That(receipt.OperationId).IsEqualTo(expected.OperationId);
            await SequenceAssert.EqualMemoryAsync(expected.OutcomePayload, receipt.OutcomePayload);
        }

        var compacted = await log.CompactThroughAsync(prefix, token);
        _ = await Assert.That(compacted).IsEqualTo(GroupCompactionOutcome.Compacted);
    }

    private static async Task<PreparedReplicaMutation[]> PrepareAsync(CancellationToken token)
    {
        var decisions = new StubCache();
        var factory = new ReplicaMutationFactory(decisions, Group, 1, TimeProvider.System, NullLogger.Instance);
        var first = factory.PrepareSet(NewOperationId(), Cache, "a", Entry("first"), 1);
        await decisions.SetEntryAsync(first.OperationId, new CacheKey(Cache, "a"), Entry("first"), token);
        var refused = await factory.PrepareTryAddAsync(NewOperationId(), Cache, "a", Entry("wrong"), 2, token);
        _ = await Assert.That(ReplicaOutcomeCodec.DecodeApplied(refused.OutcomePayload)).IsFalse();
        return [first, refused, factory.PrepareSet(NewOperationId(), Cache, "b", Entry("last"), 3)];
    }

    private sealed class SurvivingVoters : IReplicaVoteGateway
    {
        internal bool Available { get; set; }

        public Task<FollowerLogVoteResult> PreVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            ReplyAsync(nodeId, 1, lastLogIndex, lastLogTerm);

        public Task<FollowerLogVoteResult> RequestVoteAsync(string nodeId, ReplicaRpcHeader header, ulong lastLogIndex, ulong lastLogTerm, CancellationToken cancellationToken) =>
            ReplyAsync(nodeId, header.Term, lastLogIndex, lastLogTerm);

        private Task<FollowerLogVoteResult> ReplyAsync(string node, ulong term, ulong index, ulong lastTerm)
        {
            var grant = Available && !string.Equals(node, Group, StringComparison.Ordinal) && index == 3 && lastTerm == 1;
            return Task.FromResult(new FollowerLogVoteResult(grant, grant ? string.Empty : RefusalCodes.NotReady, term));
        }
    }
}
