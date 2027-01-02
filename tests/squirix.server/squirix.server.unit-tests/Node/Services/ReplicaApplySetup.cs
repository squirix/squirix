using System;
using System.Diagnostics.Metrics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Core;
using Squirix.Server.Node.Observability;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Logging;
using Squirix.Server.TestKit.Replication;
using Squirix.Server.Utils;
using static Squirix.Server.UnitTests.Node.Services.LedGroupsTestKit;
using static Squirix.Server.UnitTests.Node.Services.ReplicaOwnerTestKit;

namespace Squirix.Server.UnitTests.Node.Services;

internal static class ReplicaApplySetup
{
    internal static FollowerBatch Batch(in ReplicaLogRecord record, ulong prevLogIndex, ulong leaderCommitIndex) => new(
        [FollowerLogEntry.Of(in record)],
        "n2",
        1,
        prevLogIndex,
        prevLogIndex == 0 ? 0UL : 1UL,
        leaderCommitIndex);

    internal static ReplicaGroupAppliers CreateAppliers(ReplicaGroupRegistry registry, IRequestCache<StoredValue> cache, Meter meter) => new(
        registry,
        cache,
        "n1",
        NullLogger<ReplicaGroupAppliers>.Instance,
        new ReplicationMetrics(meter));

    /// <summary>Leads the own group n1 with a committer driving the applier of that group.</summary>
    /// <param name="registry">The registry of node n1.</param>
    /// <param name="appliers">The appliers of the served groups.</param>
    /// <returns>The committers of the led groups.</returns>
    internal static ReplicaGroupCommitters LeadOwnGroup(ReplicaGroupRegistry registry, ReplicaGroupAppliers appliers)
    {
        var led = new ReplicaGroupCommitter[1];
        led[0] = CreateGroupCommitter(registry, "n1", new ScriptedGateway(), new StubCache(), TimeProvider.System, (TimeProvider.System, null), appliers.For("n1"));
        return new ReplicaGroupCommitters(led, "n1", Owners(), TimeProvider.System);
    }

    /// <summary>Prepares a record that sets <paramref name="key" /> at <paramref name="logIndex" />.</summary>
    /// <param name="key">The key the record writes.</param>
    /// <param name="logIndex">The log index of the record.</param>
    /// <returns>The decoded record.</returns>
    /// <exception cref="InvalidOperationException">The prepared record does not decode.</exception>
    internal static ReplicaLogRecord Prepare(string key, ulong logIndex)
    {
        var factory = new ReplicaMutationFactory(new StubCache(), "n1", 1UL, TimeProvider.System, NullLogger.Instance);
        var prepared = factory.PrepareSet(NewOperationId(), "cache", key, Entry(key), logIndex);
        return ReplicaLogCodec.DecodeBorrowed(prepared.CanonicalPayload) ??
               ThrowHelper.Throw<ReplicaLogRecord>(new InvalidOperationException("The prepared record does not decode."));
    }

    internal static Task SeedAsync(ReplicaGroupRegistry registry, string groupId, ulong commitIndex, CancellationToken cancellationToken, params ReadOnlySpan<string> keys)
    {
        var records = new ReplicaLogRecord[keys.Length];
        for (var i = 0; i < keys.Length; i++)
            records[i] = Prepare(keys[i], ulong.CreateChecked(i + 1));

        return SeedAsync(registry, groupId, commitIndex, records, cancellationToken);
    }

    /// <summary>Appends records to a follower group log from index 1 and commits them through <paramref name="commitIndex" />, without applying them.</summary>
    /// <param name="registry">The open registry.</param>
    /// <param name="groupId">The follower group.</param>
    /// <param name="commitIndex">The commit index after the append.</param>
    /// <param name="records">The records, in log order from index 1.</param>
    /// <param name="cancellationToken">The test cancellation token.</param>
    /// <returns>An asynchronous operation.</returns>
    /// <exception cref="InvalidOperationException">The group log is not open or refused the records.</exception>
    internal static async Task SeedAsync(ReplicaGroupRegistry registry, string groupId, ulong commitIndex, ReplicaLogRecord[] records, CancellationToken cancellationToken)
    {
        if (!registry.TryGetLog(groupId, out var log))
            throw new InvalidOperationException($"The group log {groupId} is not open.");

        var entries = new FollowerLogEntry[records.Length];
        for (var i = 0; i < records.Length; i++)
        {
            var logIndex = ulong.CreateChecked(i + 1);
            var positioned = records[i] with { LogIndex = logIndex, Term = 1 };
            entries[i] = new FollowerLogEntry(logIndex, 1, ReplicaLogCodec.Encode(in positioned));
        }

        var appended = await log.AppendAsync(new FollowerLogAppendRequest(groupId, 1, 0, 0, commitIndex, entries), cancellationToken);
        if (!appended.Success)
            throw new InvalidOperationException($"The group log {groupId} refused the records: {appended.RefusalCode}.");

        await FollowerLogTestKit.MakeCommitDurableAsync(log, cancellationToken);
    }

    /// <summary>Returns a task that completes once the cache applied at least <paramref name="count" /> writes.</summary>
    /// <param name="cache">The local cache double.</param>
    /// <param name="count">The number of applied writes to wait for.</param>
    /// <returns>The task completing on the write that reaches the count.</returns>
    internal static Task WhenAppliedAsync(StubCache cache, int count)
    {
        var reached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        cache.OnApplied = () =>
        {
            if (cache.Applied.Count >= count)
                _ = reached.TrySetResult();
        };
        if (cache.Applied.Count >= count)
            _ = reached.TrySetResult();

        return reached.Task;
    }

    internal static ReplicaApplyService CreateApplyService(ReplicaGroupRegistry registry, ReplicaGroupAppliers appliers, TimeProvider clock) => new(
        registry,
        appliers,
        LeadOwnGroup(registry, appliers),
        ReplicaCommitterDoubles.RecoveryLifecycle.Recovered(),
        NullLogger<ReplicaApplyService>.Instance,
        clock);
}
