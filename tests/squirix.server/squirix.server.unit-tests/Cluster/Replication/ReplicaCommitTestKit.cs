using System;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Collections;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;

namespace Squirix.Server.UnitTests.Cluster.Replication;

/// <summary>Focused majority-pipeline doubles shared by contract-named tests.</summary>
internal static class ReplicaCommitTestKit
{
    /// <summary>Creates a coordinator over the supplied pipeline.</summary>
    /// <param name="pipeline">The majority pipeline double.</param>
    /// <param name="idempotency">Optional group idempotency state.</param>
    /// <param name="shutdownBudget">Optional dispose drain bound; the coordinator default (5 s) when <see langword="null" />.</param>
    /// <returns>The coordinator.</returns>
    internal static ReplicaCommitCoordinator CreateCoordinator(Pipeline pipeline, GroupIdempotencyState? idempotency = null, TimeSpan? shutdownBudget = null)
    {
        var options = new ReplicaCommitCoordinatorOptions(3, 0, 0, 2);
        var state = idempotency ?? new GroupIdempotencyState(4, TimeSpan.MaxValue, TimeProvider.System);
        return shutdownBudget is { } budget
            ? new ReplicaCommitCoordinator(options, pipeline, ReplicaFaultHooks.CreateNoOp(), state) { ObserveTimeProvider = TimeProvider.System, BudgetTimeProvider = TimeProvider.System, ShutdownBudget = budget }
            : new ReplicaCommitCoordinator(options, pipeline, ReplicaFaultHooks.CreateNoOp(), state) { BudgetTimeProvider = TimeProvider.System, ObserveTimeProvider = TimeProvider.System };
    }

    /// <summary>Majority pipeline whose followers acknowledge at once and whose first memory apply fails.</summary>
    [Mutable]
    internal sealed class FailFirstApplyPipeline : IReplicaCommitPipeline
    {
        private bool _failed;

        /// <summary>Gets the log indexes whose memory apply succeeded, in apply order.</summary>
        internal List<ulong> AppliedIndexes { get; } = [];

        public ValueTask AdvanceCommitIndexAsync(ulong commitIndex, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask<ReplicaDurableAcknowledgement> AppendFollowerAsync(int replicaIndex, PreparedReplicaMutation mutation, CancellationToken cancellationToken) =>
            ValueTask.FromResult(
                new ReplicaDurableAcknowledgement(mutation.GroupId, mutation.Term, mutation.LogIndex, mutation.OperationFingerprint, mutation.PayloadChecksum, true, true));

        public ValueTask AppendLocalAsync(OneOrMany<PreparedReplicaMutation> mutations, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask ApplyMemoryAsync(PreparedReplicaMutation mutation, CancellationToken cancellationToken)
        {
            if (!_failed)
            {
                _failed = true;
                return ValueTask.FromException(new InvalidOperationException("Injected memory apply failure after the majority."));
            }

            AppliedIndexes.Add(mutation.LogIndex);
            return ValueTask.CompletedTask;
        }

        public void RecordLaggingReplica(int replicaIndex, ulong logIndex)
        {
        }
    }

    internal sealed class Pipeline : IReplicaCommitPipeline
    {
        private readonly bool _blockFollowers;
        private readonly Dictionary<int, TaskCompletionSource<ReplicaDurableAcknowledgement>> _blockedFollowers = [];
        private readonly Lock _blockedSync = new();
        private readonly bool _failFollowers;
        private readonly TaskCompletionSource _localAppended = new(TaskCreationOptions.RunContinuationsAsynchronously);

        internal Pipeline(bool failFollowers = false, bool blockFollowers = false)
        {
            _failFollowers = failFollowers;
            _blockFollowers = blockFollowers;
        }

        internal int LocalAppendCount { get; private set; }

        internal Task LocalAppended => _localAppended.Task;

        public ValueTask AdvanceCommitIndexAsync(ulong commitIndex, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public ValueTask<ReplicaDurableAcknowledgement> AppendFollowerAsync(int replicaIndex, PreparedReplicaMutation mutation, CancellationToken cancellationToken)
        {
            if (_blockFollowers)
            {
                lock (_blockedSync)
                {
                    if (_blockedFollowers.TryGetValue(replicaIndex, out var source))
                        return new ValueTask<ReplicaDurableAcknowledgement>(source.Task);
                    source = new TaskCompletionSource<ReplicaDurableAcknowledgement>(TaskCreationOptions.RunContinuationsAsynchronously);
                    _blockedFollowers[replicaIndex] = source;
                    return new ValueTask<ReplicaDurableAcknowledgement>(source.Task);
                }
            }

            if (_failFollowers)
                return ValueTask.FromException<ReplicaDurableAcknowledgement>(new TimeoutException("follower timeout"));
            var result = new ReplicaDurableAcknowledgement(mutation.GroupId, mutation.Term, mutation.LogIndex, mutation.OperationFingerprint, mutation.PayloadChecksum, true, true);
            return ValueTask.FromResult(result);
        }

        public ValueTask AppendLocalAsync(OneOrMany<PreparedReplicaMutation> mutations, CancellationToken cancellationToken)
        {
            LocalAppendCount++;
            _ = _localAppended.TrySetResult();
            return ValueTask.CompletedTask;
        }

        public ValueTask ApplyMemoryAsync(PreparedReplicaMutation mutation, CancellationToken cancellationToken) => ValueTask.CompletedTask;

        public void RecordLaggingReplica(int replicaIndex, ulong logIndex)
        {
        }

        internal void FailBlockedFollowers()
        {
            List<TaskCompletionSource<ReplicaDurableAcknowledgement>> sources;
            lock (_blockedSync)
                sources = [.. _blockedFollowers.Values];

            foreach (var source in CollectionsMarshal.AsSpan(sources))
                _ = source.TrySetException(new TimeoutException("follower timeout"));
        }
    }
}
