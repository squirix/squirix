using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Pre-append release and post-append ambiguity contract tests.</summary>
[Immutable]
public sealed class UnknownCommitOutcomeTests : ServerUnitTestBase
{
    private const int IdempotencyCapacity = 16;
    private const int InFlightLimit = 8;
    private const int ReplicaCount = 3;
    private static readonly TimeSpan CommitBudget = TimeSpan.FromSeconds(2);

    /// <summary>A duplicate that joins after local durability shares the original append boundary.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task DuplicateRetryKeepsAppendBoundary(CancellationToken cancellationToken)
    {
        var pipeline = new ReplicaCommitTestKit.Pipeline(blockFollowers: true);
        await using var coordinator = ReplicaCommitTestKit.CreateCoordinator(pipeline);
        var mutation = ReplicaMutationTestKit.CreateMutation();
        var first = coordinator.CommitAsync(mutation, TimeSpan.FromSeconds(1), cancellationToken);
        await pipeline.LocalAppended.WaitAsync(cancellationToken);
        var duplicate = coordinator.CommitAsync(mutation, TimeSpan.FromSeconds(1), cancellationToken);

        pipeline.FailBlockedFollowers();

        var firstError = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ReadOnlyMemory<byte>>(
            first,
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        var duplicateError = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ReadOnlyMemory<byte>>(
            duplicate,
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        _ = await Assert.That(firstError.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);
        _ = await Assert.That(duplicateError.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);
        _ = await Assert.That(pipeline.LocalAppendCount).IsEqualTo(1);
    }

    /// <summary>A follower failure after local durability returns the stable ambiguous result.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task FailureAfterAppendIsCommitUnknown(CancellationToken cancellationToken)
    {
        var pipeline = new ReplicaCommitTestKit.Pipeline(true);
        await using var coordinator = ReplicaCommitTestKit.CreateCoordinator(pipeline);
        var operation = coordinator.CommitAsync(ReplicaMutationTestKit.CreateMutation(), TimeSpan.FromSeconds(1), cancellationToken);

        var error = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ReadOnlyMemory<byte>>(operation, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);
        _ = await Assert.That(error.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);
        _ = await Assert.That(pipeline.LocalAppendCount).IsEqualTo(1);
    }

    /// <summary>A definite local-append failure leaves the same index available to a later operation.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task PreAppendFailureAllowsSameIndexRetry(CancellationToken cancellationToken)
    {
        var pipeline = new RetryLocalPipeline();
        var coordinator = new ReplicaCommitCoordinator(
            new ReplicaCommitCoordinatorOptions(3, 0, 0, 8),
            pipeline,
            ReplicaFaultHooks.CreateNoOp(),
            new GroupIdempotencyState(16, TimeSpan.MaxValue, TimeProvider.System))
        { ObserveTimeProvider = TimeProvider.System, BudgetTimeProvider = TimeProvider.System };
        try
        {
            var first = coordinator.CommitAsync(CreateMutation("00000000000000000000000000000001"), TimeSpan.FromSeconds(2), cancellationToken);
            _ = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ReadOnlyMemory<byte>>(first, TimeSpan.FromSeconds(30), TimeProvider.System, cancellationToken);

            var outcome = await coordinator.CommitAsync(CreateMutation("00000000000000000000000000000002"), TimeSpan.FromSeconds(2), cancellationToken);

            await SequenceAssert.EqualAsync<byte>([7], outcome.ToArray());
            _ = await Assert.That(pipeline.LocalAppendCount).IsEqualTo(2);
        }
        finally
        {
            await coordinator.DisposeAsync();
        }
    }

    /// <summary>A definite pre-append failure can release its unresolved reservation.</summary>
    [Test]
    public async Task PreAppendFailureReleasesReservation()
    {
        var state = new GroupIdempotencyState(1, TimeSpan.MaxValue, TimeProvider.System);
        _ = await Assert.That(state.Reserve("client", "op-a", [1], GroupRecordKind.UserMutation, 1, 1, GroupReserveKit.Unlogged)).IsEqualTo(GroupIdempotencyReserveResult.Success);
        _ = await Assert.That(state.TryReleaseUnresolved("client", "op-a", 1, 1)).IsTrue();
        _ = await Assert.That(state.Reserve("client", "op-b", [2], GroupRecordKind.UserMutation, 1, 1, GroupReserveKit.Unlogged)).IsEqualTo(GroupIdempotencyReserveResult.Success);
    }

    /// <summary>A local append that fails unconfirmed is a commit-unknown outcome, and a retry with the same identity is answered the same without a second append.</summary>
    /// <param name="cancellationToken">The test cancellation token.</param>
    [Test]
    public async Task UnconfirmedLocalAppendIsCommitUnknown(CancellationToken cancellationToken)
    {
        var pipeline = new RetryLocalPipeline(new GroupLogAppendUnconfirmedException(new IOException("Injected flush failure.")));
        await using var coordinator = new ReplicaCommitCoordinator(
            new ReplicaCommitCoordinatorOptions(ReplicaCount, 0, 0, InFlightLimit),
            pipeline,
            ReplicaFaultHooks.CreateNoOp(),
            new GroupIdempotencyState(IdempotencyCapacity, TimeSpan.MaxValue, TimeProvider.System))
        { ObserveTimeProvider = TimeProvider.System, BudgetTimeProvider = TimeProvider.System };
        var mutation = CreateMutation("00000000000000000000000000000001");

        var first = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ReadOnlyMemory<byte>>(
            coordinator.CommitAsync(mutation, CommitBudget, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);
        var retry = await NodeAsyncAssert.ThrowsAsync<InvalidOperationException, ReadOnlyMemory<byte>>(
            coordinator.CommitAsync(mutation, CommitBudget, cancellationToken),
            TimeSpan.FromSeconds(30),
            TimeProvider.System,
            cancellationToken);

        _ = await Assert.That(first.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);
        _ = await Assert.That(first.InnerException).IsTypeOf<GroupLogAppendUnconfirmedException>();
        _ = await Assert.That(retry.Message).Contains(ReplicaCommitCoordinator.CommitOutcomeUnknownCode, StringComparison.Ordinal);
        _ = await Assert.That(pipeline.LocalAppendCount).IsEqualTo(1);
    }

    /// <summary>The stable internal ambiguity code is available after local append.</summary>
    [Test]
    public async Task UnknownOutcomeUsesStableCode() => _ = await Assert.That(ReplicaCommitCoordinator.CommitOutcomeUnknownCode).IsEqualTo("COMMIT_OUTCOME_UNKNOWN");

    private static PreparedReplicaMutation CreateMutation(string operationId) => new(
        new ReplicaOperationIdentity("group-a", "client", operationId, new byte[] { 1 }),
        1,
        1,
        new ReplicaMutationPayload(new byte[] { 4, 5, 6 }, new byte[] { 7 }, 1));

    [Mutable]
    private sealed class RetryLocalPipeline : IReplicaCommitPipeline
    {
        private readonly Exception _firstFailure;

        internal RetryLocalPipeline()
            : this(new InvalidOperationException("Injected pre-append failure."))
        {
        }

        internal RetryLocalPipeline(Exception firstFailure)
        {
            _firstFailure = firstFailure;
        }

        internal int LocalAppendCount { get; private set; }

        public ValueTask AdvanceCommitIndexAsync(ulong commitIndex, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask<ReplicaDurableAcknowledgement> AppendFollowerAsync(int replicaIndex, PreparedReplicaMutation mutation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(CreateAcknowledgement(mutation));

        public ValueTask AppendLocalAsync(OneOrMany<PreparedReplicaMutation> mutations, CancellationToken cancellationToken)
        {
            LocalAppendCount++;
            return LocalAppendCount == 1 ? ValueTask.FromException(_firstFailure) : ValueTask.CompletedTask;
        }

        public ValueTask ApplyMemoryAsync(PreparedReplicaMutation mutation, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public void RecordLaggingReplica(int replicaIndex, ulong logIndex)
        {
        }

        private static ReplicaDurableAcknowledgement CreateAcknowledgement(PreparedReplicaMutation mutation) => new(
            mutation.GroupId,
            mutation.Term,
            mutation.LogIndex,
            mutation.OperationFingerprint,
            mutation.PayloadChecksum,
            true,
            true);
    }
}
