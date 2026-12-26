using System;
using System.Collections.Generic;
using System.Diagnostics.Metrics;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Node.Observability;
using Squirix.Server.Storage.Replication;
using Squirix.Server.UnitTests.Support;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.Server.UnitTests.Observability;

/// <summary>Verifies stable replication instruments with bounded label sets.</summary>
[Immutable]
public sealed class ReplicationMetricsTests : ServerUnitTestBase
{
    /// <summary>Successive collections reflect both replacements and newly observed groups.</summary>
    [Test]
    public async Task CollectionReflectsGroupUpdates()
    {
        using var meter = new Meter("Squirix");
        using var listener = CreateListener(meter, out var records);
        var metrics = new ReplicationMetrics(meter);
        listener.RecordObservableInstruments();
        var first = new ReplicaStatusSnapshot("node-a", "group-a", 3, 4, 4, 10, 7, 5, true, true, true, true, true, GroupMemberState.Complete);
        metrics.ReportGroup(in first, ReplicaReadinessVerdict.Ready);
        records.Clear();
        listener.RecordObservableInstruments();
        await AssertGaugeAsync(records, "squirix_replication_term", "group-a", 4);

        var updated = new ReplicaStatusSnapshot("node-a", "group-a", 3, 6, 6, 12, 11, 9, true, true, true, true, true, GroupMemberState.Complete);
        var added = new ReplicaStatusSnapshot("node-a", "group-b", 3, 8, 8, 14, 13, 12, true, true, true, true, true, GroupMemberState.Complete);
        metrics.ReportGroup(in updated, ReplicaReadinessVerdict.Ready);
        metrics.ReportGroup(in added, ReplicaReadinessVerdict.Ready);
        records.Clear();
        listener.RecordObservableInstruments();
        await AssertGaugeAsync(records, "squirix_replication_term", "group-a", 6);
        await AssertGaugeAsync(records, "squirix_replication_commit_index", "group-a", 11);
        await AssertGaugeAsync(records, "squirix_replication_term", "group-b", 8);

        records.Clear();
        listener.RecordObservableInstruments();
        await AssertGaugeAsync(records, "squirix_replication_term", "group-a", 6);
        await AssertGaugeAsync(records, "squirix_replication_term", "group-b", 8);
    }

    /// <summary>Verifies each new operation a led group refused for a full idempotency state is counted once on that group.</summary>
    [Test]
    public async Task CountsIdempotencyRefusals()
    {
        using var meter = new Meter("Squirix");
        using var listener = CreateListener(meter, out var records);
        var metrics = new ReplicationMetrics(meter);

        metrics.ReportIdempotencyRefusal("node-a", "node-a");
        metrics.ReportIdempotencyRefusal("node-a", "node-a");
        metrics.ReportIdempotencyRefusal("node-a", "node-b");

        _ = await Assert.That(Count(records, "squirix_replication_idempotency_refusals_total", null)).IsEqualTo(2);
    }

    /// <summary>Verifies each refused inconsistent log record is counted once on the owned group.</summary>
    [Test]
    public async Task CountsInconsistentRecords()
    {
        using var meter = new Meter("Squirix");
        using var listener = CreateListener(meter, out var records);
        var metrics = new ReplicationMetrics(meter);

        metrics.ReportInconsistentRecord("node-a", "node-a");
        metrics.ReportInconsistentRecord("node-a", "node-a");

        _ = await Assert.That(Count(records, "squirix_replication_inconsistent_records_total", null)).IsEqualTo(2);
    }

    /// <summary>Verifies instrument names are stable and labels stay bounded to node, group, scope, and reason.</summary>
    [Test]
    public async Task ExposesStableMetricsWithBoundedLabels()
    {
        using var meter = new Meter("Squirix");
        using var listener = CreateListener(meter, out var records);
        var metrics = new ReplicationMetrics(meter);

        var ready = new ReplicaStatusSnapshot("node-a", "group-a", 3, 4, 4, 10, 7, 5, true, true, true, true, true, GroupMemberState.Complete);
        metrics.ReportGroup(in ready, ReplicaReadinessVerdict.Ready);

        var topologyMismatch = new ReplicaStatusSnapshot("node-a", "group-b", 3, 6, 6, 3, 3, 3, false, true, true, true, true, GroupMemberState.Complete);
        metrics.ReportGroup(in topologyMismatch, ReplicaReadinessVerdict.TopologyMismatch);
        metrics.ReportGroup(in topologyMismatch, ReplicaReadinessVerdict.TopologyMismatch);

        var generationMismatch = new ReplicaStatusSnapshot("node-a", "group-c", 3, 6, 6, 3, 3, 3, true, false, true, true, true, GroupMemberState.Complete);
        metrics.ReportGroup(in generationMismatch, ReplicaReadinessVerdict.TopologyMismatch);

        // A staggered mismatch raises each reason exactly once on its own transition.
        var staggeredTopology = new ReplicaStatusSnapshot("node-a", "group-d", 3, 6, 6, 3, 3, 3, false, true, true, true, true, GroupMemberState.Complete);
        metrics.ReportGroup(in staggeredTopology, ReplicaReadinessVerdict.TopologyMismatch);
        var staggeredBoth = new ReplicaStatusSnapshot("node-a", "group-d", 3, 6, 6, 3, 3, 3, false, false, true, true, true, GroupMemberState.Complete);
        metrics.ReportGroup(in staggeredBoth, ReplicaReadinessVerdict.TopologyMismatch);
        metrics.ReportGroup(in staggeredBoth, ReplicaReadinessVerdict.TopologyMismatch);

        listener.RecordObservableInstruments();

        await AssertReportsTotalAsync(records, 7);
        await AssertMismatchTotalAsync(records, "group-b", "topology", 1);
        await AssertMismatchTotalAsync(records, "group-c", "generation", 1);
        await AssertMismatchTotalAsync(records, "group-d", "topology", 1);
        await AssertMismatchTotalAsync(records, "group-d", "generation", 1);
        await AssertGaugeAsync(records, "squirix_replication_term", "group-a", 4);
        await AssertGaugeAsync(records, "squirix_replication_commit_index", "group-a", 7);
        await AssertGaugeAsync(records, "squirix_replication_applied_index", "group-a", 5);
        await AssertGaugeAsync(records, "squirix_replication_commit_lag_entries", "group-a", 3);
        await AssertGaugeAsync(records, "squirix_replication_apply_lag_entries", "group-a", 2);
        await AssertGaugeAsync(records, "squirix_replication_topology_match", "group-a", 1);
        await AssertGaugeAsync(records, "squirix_replication_generation_match", "group-a", 1);
        await AssertGaugeAsync(records, "squirix_replication_ready", "group-a", 1);
        await AssertGaugeAsync(records, "squirix_replication_term", "group-b", 6);
        await AssertGaugeAsync(records, "squirix_replication_topology_match", "group-b", 0);
        await AssertGaugeAsync(records, "squirix_replication_ready", "group-b", 0);
        await AssertLabelSetsAreBoundedAsync(records);
    }

    /// <summary>Unchanged reports share an array; an update publishes a new array without changing the previous one.</summary>
    [Test]
    public async Task GroupSnapshotIsReusedUntilReport()
    {
        using var meter = new Meter("Squirix");
        var metrics = new ReplicationMetrics(meter);
        var report = new ReplicaStatusSnapshot("node-a", "group-a", 3, 4, 4, 10, 7, 5, true, true, true, true, true, GroupMemberState.Complete);
        metrics.ReportGroup(in report, ReplicaReadinessVerdict.Ready);
        var first = metrics.SnapshotGroups();
        var original = first[0];
        var second = metrics.SnapshotGroups();
        _ = await Assert.That(ReferenceEquals(first, second)).IsTrue();

        var updated = new ReplicaStatusSnapshot("node-a", "group-a", 3, 6, 6, 12, 11, 9, true, true, true, true, true, GroupMemberState.Complete);
        metrics.ReportGroup(in updated, ReplicaReadinessVerdict.Ready);
        var third = metrics.SnapshotGroups();
        _ = await Assert.That(ReferenceEquals(first, third)).IsFalse();
        _ = await Assert.That(first[0]).IsEqualTo(original);
        _ = await Assert.That(third[0]).IsNotEqualTo(original);
        _ = await Assert.That(ReferenceEquals(third, metrics.SnapshotGroups())).IsTrue();
    }

    /// <summary>Verifies each commit round of a led group records the number of writes it carried on that group.</summary>
    [Test]
    public async Task RecordsCommitBatchSizes()
    {
        using var meter = new Meter("Squirix");
        using var listener = CreateListener(meter, out var records);
        var metrics = new ReplicationMetrics(meter);

        metrics.CommitBatches.Record("node-a", "node-a", 8);
        metrics.CommitBatches.Record("node-a", "node-a", 1);

        _ = await Assert.That(Count(records, "squirix_replication_commit_batch_size", null)).IsEqualTo(2);
        _ = await Assert.That(records[0].Value + records[1].Value).IsEqualTo(9d);
    }

    /// <summary>Verifies the role gauge reports the election role of each observed group, a follower unless the snapshot names another.</summary>
    [Test]
    public async Task ReportsElectionRole()
    {
        using var meter = new Meter("Squirix");
        using var listener = CreateListener(meter, out var records);
        var metrics = new ReplicationMetrics(meter);

        var leading = new ReplicaStatusSnapshot("node-a", "group-a", 3, 4, 4, 10, 7, 7, true, true, true, true, true, GroupMemberState.Complete)
        {
            Role = ReplicaElectionRole.AuthorizedLeader,
        };
        var promoting = new ReplicaStatusSnapshot("node-a", "group-b", 3, 5, 5, 10, 7, 7, true, true, true, false, true, GroupMemberState.Complete)
        {
            Role = ReplicaElectionRole.Leader,
        };
        var following = new ReplicaStatusSnapshot("node-a", "group-c", 3, 4, 4, 10, 7, 7, true, true, true, false, true, GroupMemberState.Complete);
        metrics.ReportGroup(in leading, ReplicaReadinessVerdict.Ready);
        metrics.ReportGroup(in promoting, ReplicaReadinessVerdict.Ready);
        metrics.ReportGroup(in following, ReplicaReadinessVerdict.Ready);
        listener.RecordObservableInstruments();

        await AssertGaugeAsync(records, "squirix_replication_role", "group-a", 4);
        await AssertGaugeAsync(records, "squirix_replication_role", "group-b", 3);
        await AssertGaugeAsync(records, "squirix_replication_role", "group-c", 0);
    }

    /// <summary>Verifies the group idempotency outcomes given up to make room are reported per node and group as the snapshot carries them.</summary>
    [Test]
    public async Task ReportsIdempotencyCapacityEvictions()
    {
        using var meter = new Meter("Squirix");
        using var listener = CreateListener(meter, out var records);
        var metrics = new ReplicationMetrics(meter);

        var owned = new ReplicaStatusSnapshot("node-a", "node-a", 3, 4, 4, 30, 30, 30, true, true, true, true, true, GroupMemberState.Complete)
        {
            IdempotencyCapacityEvictions = 7,
            IdempotencyOutcomeBytes = 4096,
        };
        metrics.ReportGroup(in owned, ReplicaReadinessVerdict.Ready);
        listener.RecordObservableInstruments();

        await AssertGaugeAsync(records, "squirix_replication_idempotency_capacity_evictions_total", "node-a", 7);
        await AssertGaugeAsync(records, "squirix_replication_idempotency_outcome_bytes", "node-a", 4096);
    }

    /// <summary>
    /// Verifies the group log retention gauges follow the observed snapshot, and the compaction counters count compactions and skipped
    /// compactions by the closed outcome name.
    /// </summary>
    [Test]
    public async Task ReportsLogRetentionAndCompactions()
    {
        using var meter = new Meter("Squirix");
        using var listener = CreateListener(meter, out var records);
        var metrics = new ReplicationMetrics(meter);

        var owned = new ReplicaStatusSnapshot("node-a", "node-a", 3, 4, 4, 30, 30, 30, true, true, true, true, true, GroupMemberState.Complete)
        {
            LogBytes = 4096,
            RetainedEntries = 12,
            SnapshotIndex = 18,
        };
        metrics.ReportGroup(in owned, ReplicaReadinessVerdict.Ready);
        metrics.ReportCompaction("node-a", "node-a", "compacted");
        metrics.ReportCompaction("node-a", "node-a", "compacted_past_follower");
        metrics.ReportCompactionSkipped("node-a", "node-a", "follower_behind");
        metrics.ReportCompactionSkipped("node-a", "node-a", "follower_behind");
        metrics.ReportCompactionSkipped("node-a", "node-a", "snapshot_too_large");
        listener.RecordObservableInstruments();

        await AssertGaugeAsync(records, "squirix_replication_log_bytes", "node-a", 4096);
        await AssertGaugeAsync(records, "squirix_replication_log_retained_entries", "node-a", 12);
        await AssertGaugeAsync(records, "squirix_replication_snapshot_index", "node-a", 18);
        _ = await Assert.That(Count(records, "squirix_replication_log_compactions_total", "compacted")).IsEqualTo(1);
        _ = await Assert.That(Count(records, "squirix_replication_log_compactions_total", "compacted_past_follower")).IsEqualTo(1);
        _ = await Assert.That(Count(records, "squirix_replication_log_compaction_skipped_total", "follower_behind")).IsEqualTo(2);
        _ = await Assert.That(Count(records, "squirix_replication_log_compaction_skipped_total", "snapshot_too_large")).IsEqualTo(1);
    }

    /// <summary>Verifies a group whose copy on this node is not complete reports a ready gauge of zero.</summary>
    [Test]
    public async Task UnseededCopyReportsNotReady()
    {
        using var meter = new Meter("Squirix");
        using var listener = CreateListener(meter, out var records);
        var metrics = new ReplicationMetrics(meter);

        var unseeded = new ReplicaStatusSnapshot("node-a", "group-a", 3, 0, 0, 0, 0, 0, true, true, true, false, false, GroupMemberState.Unseeded);
        metrics.ReportGroup(in unseeded, ReplicaReadinessVerdict.Unseeded);
        listener.RecordObservableInstruments();

        await AssertGaugeAsync(records, "squirix_replication_ready", "group-a", 0);
    }

    private static async Task AssertGaugeAsync(List<MeasurementRecord> records, string name, string group, double expected)
    {
        var found = false;
        for (var i = 0; i < records.Count; i++)
        {
            if (!string.Equals(records[i].Name, name, StringComparison.Ordinal) || !string.Equals(records[i].Group, group, StringComparison.Ordinal))
                continue;

            _ = await Assert.That(records[i].Value).IsEqualTo(expected);
            found = true;
        }

        _ = await Assert.That(found).IsTrue().Because($"Expected gauge '{name}' for group '{group}'.");
    }

    private static async Task AssertLabelSetsAreBoundedAsync(List<MeasurementRecord> records)
    {
        for (var i = 0; i < records.Count; i++)
        {
            var record = records[i];
            _ = await Assert.That(record.Name).StartsWith("squirix_replication_", StringComparison.Ordinal);
            _ = await Assert.That(record.Scope == null || string.Equals(record.Scope, "replication", StringComparison.Ordinal)).IsTrue();
            _ = await Assert.That(
                                 record.Reason == null || string.Equals(record.Reason, "topology", StringComparison.Ordinal) ||
                                 string.Equals(record.Reason, "generation", StringComparison.Ordinal))
                            .IsTrue();
            _ = await Assert.That(record.Node != null || record.Group != null).IsTrue();
        }
    }

    private static async Task AssertMismatchTotalAsync(List<MeasurementRecord> records, string group, string reason, int expectedCount)
    {
        var count = 0;
        for (var i = 0; i < records.Count; i++)
        {
            if (!string.Equals(records[i].Name, "squirix_replication_topology_mismatch_total", StringComparison.Ordinal))
                continue;

            if (!string.Equals(records[i].Group, group, StringComparison.Ordinal) || !string.Equals(records[i].Reason, reason, StringComparison.Ordinal))
                continue;
            _ = await Assert.That(records[i].Node).IsEqualTo("node-a");
            count++;
        }

        _ = await Assert.That(count).IsEqualTo(expectedCount);
    }

    private static async Task AssertReportsTotalAsync(List<MeasurementRecord> records, int expectedCount)
    {
        var count = 0;
        for (var i = 0; i < records.Count; i++)
        {
            if (!string.Equals(records[i].Name, "squirix_replication_status_reports_total", StringComparison.Ordinal))
                continue;

            _ = await Assert.That(records[i].Node).IsEqualTo("node-a");
            _ = await Assert.That(records[i].Scope).IsEqualTo("replication");
            count++;
        }

        _ = await Assert.That(count).IsEqualTo(expectedCount);
    }

    private static int Count(List<MeasurementRecord> records, string name, string? reason)
    {
        var count = 0;
        for (var i = 0; i < records.Count; i++)
        {
            var record = records[i];
            if (string.Equals(record.Name, name, StringComparison.Ordinal) && string.Equals(record.Reason, reason, StringComparison.Ordinal) &&
                string.Equals(record.Node, "node-a", StringComparison.Ordinal) && string.Equals(record.Group, "node-a", StringComparison.Ordinal))
                count++;
        }

        return count;
    }

    private static MeterListener CreateListener(Meter meter, out List<MeasurementRecord> records)
    {
        var captured = new List<MeasurementRecord>();
        records = captured;
        var listener = new MeterListener
        {
            InstrumentPublished = (instrument, target) =>
            {
                if (ReferenceEquals(instrument.Meter, meter))
                    target.EnableMeasurementEvents(instrument, captured);
            },
        };
        listener.SetMeasurementEventCallback<long>(static (instrument, value, tags, state) => Record(state, instrument.Name, value, tags));
        listener.SetMeasurementEventCallback<int>(static (instrument, value, tags, state) => Record(state, instrument.Name, value, tags));
        listener.Start();
        return listener;
    }

    private static string? FindTag(ReadOnlySpan<KeyValuePair<string, object?>> tags, string key)
    {
        for (var i = 0; i < tags.Length; i++)
        {
            if (string.Equals(tags[i].Key, key, StringComparison.Ordinal))
                return tags[i].Value as string;
        }

        return null;
    }

    private static void Record(object? state, string name, long value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        if (state is List<MeasurementRecord> captured)
        {
            captured.Add(
                new MeasurementRecord(name, value, FindTag(tags, "node"), FindTag(tags, "group"), FindTag(tags, "scope"), FindTag(tags, "reason") ?? FindTag(tags, "outcome")));
        }
    }

    private static void Record(object? state, string name, int value, ReadOnlySpan<KeyValuePair<string, object?>> tags)
    {
        if (state is List<MeasurementRecord> captured)
        {
            captured.Add(
                new MeasurementRecord(name, value, FindTag(tags, "node"), FindTag(tags, "group"), FindTag(tags, "scope"), FindTag(tags, "reason") ?? FindTag(tags, "outcome")));
        }
    }

    private sealed class MeasurementRecord
    {
        internal MeasurementRecord(string name, double value, string? node, string? group, string? scope, string? reason)
        {
            Name = name;
            Value = value;
            Node = node;
            Group = group;
            Scope = scope;
            Reason = reason;
        }

        internal string? Group { get; }

        internal string Name { get; }

        internal string? Node { get; }

        internal string? Reason { get; }

        internal string? Scope { get; }

        internal double Value { get; }
    }
}
