using System;
using System.Collections.Concurrent;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>RF=2 entries left locally appended but unapplied by their own commit, and how they are applied later.</summary>
[Immutable]
public sealed class ReplicaPendingApplyTests : ServerUnitTestBase
{
    private const string ForeignOperationId = "00000000000000000000000000000002";

    /// <summary>
    /// Caller-scoped async-local operation id standing in for the RPC idempotency scope that stamps cache-WAL frames: both flow with the
    /// execution context, which is what the coordinator must not carry into a re-applied earlier entry.
    /// </summary>
    private static readonly TimeSpan CommitBudget = TimeSpan.FromMilliseconds(200);

    /// <summary>The coordinator's bound on the first wait of background follower observation, as the due time its timer is armed with.</summary>
    private static readonly TimeSpan ObserveBound = TimeSpan.FromSeconds(5);

    /// <summary>Past the coordinator's 5 s bound on the first wait of background follower observation.</summary>
    private static readonly TimeSpan PastObserveBound = TimeSpan.FromSeconds(6);

    private static readonly TimeSpan StallTimeout = TimeSpan.FromSeconds(10);

    /// <summary>A committed control entry must not appear as a client receipt in a transfer snapshot.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task AppliedControlLeavesNoClientReceipt(CancellationToken cancellationToken)
    {
        var state = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        var pipeline = new ReplicaCommitTestKit.Pipeline();
        await using var coordinator = ReplicaCommitTestKit.CreateCoordinator(pipeline, state);
        var control = CreateMutation(1, "00000000000000000000000000000001", 11) with { IsControlRecord = true };
        _ = await coordinator.CommitAsync(control, StallTimeout, cancellationToken);
        _ = await Assert.That(pipeline.LocalAppendCount).IsEqualTo(1);
        _ = await Assert.That(state.Lookup(control.OperationScope, control.OperationId, control.OperationFingerprint.Span, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That(state.HasUnresolvedThrough(1)).IsFalse();
        _ = await Assert.That(state.ExportResolved(out _).Count).IsEqualTo(0);
    }

    /// <summary>A lost response after applying a control cannot pin a completed log prefix or block its snapshot.</summary>
    /// <param name="responseReady">Fail at response preparation instead of immediately after apply.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    public async Task AppliedControlUnpinsBeforeReplyFailure(bool responseReady, CancellationToken cancellationToken)
    {
        var provider = TimeProvider.System;
        var state = new GroupIdempotencyState(4, TimeSpan.MaxValue, provider);
        var pipeline = new ScriptedPipeline(false);
        pipeline.ReleaseFollower();
        var stage = responseReady ? ReplicaCommitStage.ResponseReady : ReplicaCommitStage.MemoryApplied;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var fault = new InvalidOperationException("Injected failure after control application.");
        var hooks = ReplicaFaultHooks.CreateAtStage(stage, entered, Task.FromException(fault));
        var options = new ReplicaCommitCoordinatorOptions(2, 0, 0, 1);
        await using var coordinator = new ReplicaCommitCoordinator(options, pipeline, hooks, state) { ObserveTimeProvider = provider, BudgetTimeProvider = provider };
        var control = CreateMutation(1, "00000000000000000000000000000001", 11) with { IsControlRecord = true };
        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ReadOnlyMemory<byte>>(
            coordinator.CommitAsync(control, StallTimeout, cancellationToken),
            StallTimeout,
            provider,
            cancellationToken);

        _ = await Assert.That(entered.Task.IsCompletedSuccessfully).IsTrue();
        _ = await Assert.That(failure.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);
        _ = await Assert.That(ReferenceEquals(failure.InnerException, fault)).IsTrue();
        await SequenceAssert.EqualAsync([1UL], pipeline.AppliedIndexes());
        _ = await Assert.That(coordinator.HasPendingApply).IsFalse();
        _ = await Assert.That(state.HasUnresolvedThrough(1)).IsFalse();
        _ = await Assert.That(state.Lookup(control.OperationScope, control.OperationId, control.OperationFingerprint.Span, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That(state.ExportResolved(out _).Count).IsEqualTo(0);
        int outstanding;
        lock (coordinator.OwnedSync)
            outstanding = coordinator.Operations.Count;
        _ = await Assert.That(outstanding).IsEqualTo(0);
    }

    /// <summary>
    /// Disposal stops background follower observation that is still waiting, past its first bound, for a follower that never answers,
    /// instead of waiting out the drain bound (a budget far above the test guard, so only a stopped observer lets dispose return in time).
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DisposeStopsUnboundedFollowerObserver(CancellationToken cancellationToken)
    {
        var pipeline = new ScriptedPipeline(false);
        var budgetClock = new DueTimerClock(CommitBudget);
        var observeClock = new DueTimerClock(ObserveBound);
        var coordinator = new ReplicaCommitCoordinator(
            new ReplicaCommitCoordinatorOptions(2, 0, 0, 1),
            pipeline,
            ReplicaFaultHooks.CreateNoOp(),
            new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System))
        {
            BudgetTimeProvider = budgetClock,
            ObserveTimeProvider = observeClock,
            ShutdownBudget = TimeSpan.FromMinutes(5),
        };
        var commit = coordinator.CommitAsync(CreateMutation(1, "00000000000000000000000000000001", 11), CommitBudget, cancellationToken);
        var commitTask = commit.AsTask();
        try
        {
            await pipeline.FollowerEntered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(await budgetClock.TimerCreated.WaitAsync(StallTimeout, cancellationToken)).IsTrue();
            budgetClock.Advance(CommitBudget);
            var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(commitTask, StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(error.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);

            // The observer is past its first bound once the observe clock moved beyond it, so only disposal can stop it.
            _ = await Assert.That(await observeClock.TimerCreated.WaitAsync(StallTimeout, cancellationToken)).IsTrue();
            observeClock.Advance(PastObserveBound);

            await coordinator.DisposeAsync().AsTask().WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        }
        finally
        {
            pipeline.ReleaseFollower();
        }
    }

    /// <summary>A foreign commit finishes the earlier control before resolving only the new client's outcome.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailedControlPinsUntilForeignApply(CancellationToken cancellationToken)
    {
        var system = TimeProvider.System;
        var state = new GroupIdempotencyState(4, TimeSpan.MaxValue, system);
        var pipeline = new ReplicaCommitTestKit.FailFirstApplyPipeline();
        var options = new ReplicaCommitCoordinatorOptions(2, 0, 0, 1);
        var op = ReplicaFaultHooks.CreateNoOp();
        await using var coordinator = new ReplicaCommitCoordinator(options, pipeline, op, state) { ObserveTimeProvider = system, BudgetTimeProvider = system };
        var control = CreateMutation(1, "00000000000000000000000000000001", 11) with { IsControlRecord = true };
        var failure = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ReadOnlyMemory<byte>>(
            coordinator.CommitAsync(control, StallTimeout, cancellationToken),
            StallTimeout,
            system,
            cancellationToken);
        _ = await Assert.That(failure.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);
        _ = await Assert.That(state.Lookup(control.OperationScope, control.OperationId, control.OperationFingerprint.Span, out _)).IsEqualTo(GroupIdempotencyLookup.Unresolved);
        _ = await Assert.That(state.HasUnresolvedThrough(1)).IsTrue();
        _ = await Assert.That(state.ExportResolved(out _).Count).IsEqualTo(0);

        var client = CreateMutation(2, ForeignOperationId, 22);
        var response = await coordinator.CommitAsync(client, StallTimeout, cancellationToken);
        await SequenceAssert.EqualMemoryAsync(client.OutcomePayload, response);
        await SequenceAssert.EqualAsync([1UL, 2UL], pipeline.AppliedIndexes);
        _ = await Assert.That(state.HasUnresolvedThrough(2)).IsFalse();
        _ = await Assert.That(state.Lookup(control.OperationScope, control.OperationId, control.OperationFingerprint.Span, out _)).IsEqualTo(GroupIdempotencyLookup.Miss);
        _ = await Assert.That(state.Lookup(client.OperationScope, client.OperationId, client.OperationFingerprint.Span, out var retained)).IsEqualTo(GroupIdempotencyLookup.Found);
        await SequenceAssert.EqualMemoryAsync(client.OutcomePayload, retained.OutcomePayload);
        var exported = state.ExportResolved(out _, client.LogIndex);
        _ = await Assert.That(exported.Count).IsEqualTo(1);
        _ = await Assert.That(exported[0].OperationId).IsEqualTo(client.OperationId);
        await SequenceAssert.EqualMemoryAsync(client.OutcomePayload, exported[0].OutcomePayload);
    }

    /// <summary>
    /// A follower acknowledgement arriving after background observation's first bounded wait expired still completes the majority: the
    /// entry is applied and its idempotency record resolved, nothing stays pending, and the coordinator commits the next write.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LateAckAfterObserveTimeoutResolves(CancellationToken cancellationToken)
    {
        var pipeline = new ScriptedPipeline(false);
        var idempotency = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        var budgetClock = new DueTimerClock(CommitBudget);
        var observeClock = new DueTimerClock(ObserveBound);
        await using var coordinator = new ReplicaCommitCoordinator(new ReplicaCommitCoordinatorOptions(2, 0, 0, 1), pipeline, ReplicaFaultHooks.CreateNoOp(), idempotency)
        {
            BudgetTimeProvider = budgetClock,
            ObserveTimeProvider = observeClock,
        };
        var mutation = CreateMutation(1, "00000000000000000000000000000001", 11);
        var commit = coordinator.CommitAsync(mutation, CommitBudget, cancellationToken);
        var commitTask = commit.AsTask();
        await pipeline.FollowerEntered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        _ = await Assert.That(await budgetClock.TimerCreated.WaitAsync(StallTimeout, cancellationToken)).IsTrue();
        budgetClock.Advance(CommitBudget);
        var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(commitTask, StallTimeout, TimeProvider.System, cancellationToken);
        _ = await Assert.That(error.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);

        _ = await Assert.That(await observeClock.TimerCreated.WaitAsync(StallTimeout, cancellationToken)).IsTrue();
        observeClock.Advance(PastObserveBound);
        pipeline.ReleaseFollower();
        await pipeline.FirstApplied.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);

        // The committer's pre-prepare drive: nothing is left pending, so writes are accepted again.
        _ = await Assert.That(await coordinator.ApplyCommittedAsync()).IsTrue();
        _ = await coordinator.CommitAsync(CreateMutation(2, ForeignOperationId, 12), StallTimeout, cancellationToken);

        var lookup = idempotency.Lookup(mutation.OperationScope, mutation.OperationId, mutation.OperationFingerprint.Span, out var record);
        _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
        await SequenceAssert.EqualMemoryAsync(mutation.OutcomePayload, record.OutcomePayload);
        await SequenceAssert.EqualAsync([1UL, 2UL], pipeline.AppliedIndexes());
    }

    /// <summary>
    /// A follower acknowledgement arriving after the commit budget gave up on the majority commits and applies the entry in the
    /// background, and resolves its idempotency record so a same-identity retry replays the outcome instead of staying unknown.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task LateMajorityResolvesPendingApply(CancellationToken cancellationToken)
    {
        var pipeline = new ScriptedPipeline(false);
        var idempotency = new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        var budgetClock = new DueTimerClock(CommitBudget);
        var coordinator = new ReplicaCommitCoordinator(new ReplicaCommitCoordinatorOptions(2, 0, 0, 1), pipeline, ReplicaFaultHooks.CreateNoOp(), idempotency)
        {
            ObserveTimeProvider = TimeProvider.System,
            BudgetTimeProvider = budgetClock,
        };
        var mutation = CreateMutation(1, "00000000000000000000000000000001", 11);
        var commit = coordinator.CommitAsync(mutation, CommitBudget, cancellationToken);
        var commitTask = commit.AsTask();
        try
        {
            await pipeline.FollowerEntered.WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(await budgetClock.TimerCreated.WaitAsync(StallTimeout, cancellationToken)).IsTrue();
            budgetClock.Advance(CommitBudget);
            var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException>(commitTask, StallTimeout, TimeProvider.System, cancellationToken);
            _ = await Assert.That(error.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);
            _ = await Assert.That(pipeline.Applied.IsEmpty).IsTrue();

            pipeline.ReleaseFollower();
        }
        finally
        {
            // Disposal drains the background follower observation, which owns the late-majority apply.
            await coordinator.DisposeAsync().AsTask().WaitAsync(StallTimeout, TimeProvider.System, cancellationToken);
        }

        var lookup = idempotency.Lookup(mutation.OperationScope, mutation.OperationId, mutation.OperationFingerprint.Span, out var record);
        _ = await Assert.That(lookup).IsEqualTo(GroupIdempotencyLookup.Found);
        await SequenceAssert.EqualMemoryAsync(mutation.OutcomePayload, record.OutcomePayload);
        await SequenceAssert.EqualAsync([1UL], pipeline.CommitIndexes.ToArray());
        await SequenceAssert.EqualAsync([1UL], pipeline.AppliedIndexes());
    }

    /// <summary>
    /// A later commit that re-applies an earlier entry runs it without the later commit's execution context, so the earlier entry does not
    /// observe the later caller's async-local scope (in production, the RPC idempotency scope that stamps its cache-WAL frame with a foreign
    /// operation id); the later commit's own entry keeps its scope.
    /// </summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task ReappliedEntryNotStampedWithForeignId(CancellationToken cancellationToken)
    {
        var pipeline = new ScriptedPipeline(true);
        var time = TimeProvider.System;
        var groupIdempotencyState = new GroupIdempotencyState(4, TimeSpan.MaxValue, time);
        var options = new ReplicaCommitCoordinatorOptions(2, 0, 0, 1);
        var op = ReplicaFaultHooks.CreateNoOp();
        await using var coordinator = new ReplicaCommitCoordinator(options, pipeline, op, groupIdempotencyState) { ObserveTimeProvider = time, BudgetTimeProvider = time };
        pipeline.ReleaseFollower();
        var firstError = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ReadOnlyMemory<byte>>(
            coordinator.CommitAsync(CreateMutation(1, "00000000000000000000000000000001", 11), StallTimeout, cancellationToken),
            TimeSpan.FromSeconds(30),
            time,
            cancellationToken);
        _ = await Assert.That(firstError.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);

        using var activity = new Activity(nameof(ReplicaPendingApplyTests));
        _ = activity.Start();
        activity.SetCustomProperty(nameof(ForeignOperationId), ForeignOperationId);
        _ = await coordinator.CommitAsync(CreateMutation(2, ForeignOperationId, 12), StallTimeout, cancellationToken);

        await SequenceAssert.EqualAsync([1UL, 2UL], pipeline.AppliedIndexes());
        _ = await Assert.That(pipeline.StampFor(1)).IsNull();
        _ = await Assert.That(pipeline.StampFor(2)).IsEqualTo(ForeignOperationId);
    }

    private static PreparedReplicaMutation CreateMutation(ulong logIndex, string operationId, byte outcome) => new(
        new ReplicaOperationIdentity("group-a", "client", operationId, new byte[] { 1 }),
        1,
        logIndex,
        new ReplicaMutationPayload(new byte[] { 2 }, new[] { outcome }, 4));

    /// <summary>
    /// Majority pipeline whose follower acknowledges once released, optionally fails its first memory apply, and records the commit
    /// indexes, the applied entries, and the caller operation id each apply ran under.
    /// </summary>
    [ThreadSafe]
    private sealed class ScriptedPipeline : IReplicaCommitPipeline
    {
        private readonly TaskCompletionSource _firstApplied = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _followerEntered = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _followerReleased = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private int _failFirstApply;

        internal ScriptedPipeline(bool failFirstApply)
        {
            _failFirstApply = failFirstApply ? 1 : 0;
        }

        internal ConcurrentQueue<(ulong Index, string? OperationId)> Applied { get; } = new();

        internal ConcurrentQueue<ulong> CommitIndexes { get; } = new();

        internal Task FirstApplied => _firstApplied.Task;

        /// <summary>Gets a task that completes when the follower append started and waits for its release.</summary>
        internal Task FollowerEntered => _followerEntered.Task;

        public ValueTask AdvanceCommitIndexAsync(ulong commitIndex, CancellationToken cancellationToken)
        {
            CommitIndexes.Enqueue(commitIndex);
            return ValueTask.CompletedTask;
        }

        public async ValueTask<ReplicaDurableAcknowledgement> AppendFollowerAsync(int replicaIndex, PreparedReplicaMutation mutation, CancellationToken cancellationToken)
        {
            // The follower ignores the majority budget, as a slow peer does: its acknowledgement arrives only once released.
            _ = _followerEntered.TrySetResult();
            await _followerReleased.Task.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            return new ReplicaDurableAcknowledgement(mutation.GroupId, mutation.Term, mutation.LogIndex, mutation.OperationFingerprint, mutation.PayloadChecksum, true, true);
        }

        public ValueTask AppendLocalAsync(OneOrMany<PreparedReplicaMutation> mutations, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask ApplyMemoryAsync(PreparedReplicaMutation mutation, CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _failFirstApply, 0) == 1)
                return ValueTask.FromException(new InvalidOperationException("Injected memory apply failure after the majority."));

            Applied.Enqueue((mutation.LogIndex, Activity.Current?.GetCustomProperty(nameof(ForeignOperationId)) as string));
            _ = _firstApplied.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public void RecordLaggingReplica(int replicaIndex, ulong logIndex)
        {
        }

        internal ulong[] AppliedIndexes()
        {
            var applied = Applied.ToArray();
            var indexes = new ulong[applied.Length];
            for (var i = 0; i < applied.Length; i++)
                indexes[i] = applied[i].Index;

            return indexes;
        }

        internal void ReleaseFollower() => _ = _followerReleased.TrySetResult();

        internal string? StampFor(ulong index)
        {
            foreach (var (applied, operationId) in Applied)
            {
                if (applied == index)
                    return operationId;
            }

            throw new InvalidOperationException($"Entry {index} was never applied.");
        }
    }
}
