using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Diagnostics;
using System.Threading.Tasks;
using Squirix.Server.Attributes;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Journaling.Abstractions;

namespace Squirix.Server.Node.Observability;

/// <summary>OpenTelemetry-backed <see cref="IJournalOperationTracer" /> implementation.</summary>
[Immutable]
internal sealed class OpenTelemetryJournalOperationTracer : IJournalOperationTracer
{
    private static readonly FrozenDictionary<JournalOperationKind, string> SpanNames = new Dictionary<JournalOperationKind, string>
    {
        [JournalOperationKind.Put] = "journal.put",
        [JournalOperationKind.Remove] = "journal.remove",
        [JournalOperationKind.AwaitDurabilityCommit] = "journal.await_durability",
        [JournalOperationKind.WaitForStartup] = "journal.wait_startup",
        [JournalOperationKind.SnapshotCut] = "journal.snapshot_cut",
    }.ToFrozenDictionary();

    /// <inheritdoc />
    bool IJournalOperationTracer.IsEnabled => ActivitySourceHolder.HasListeners;

    /// <inheritdoc />
    IJournalOperationTraceScope? IJournalOperationTracer.Begin(JournalOperationKind kind, in JournalOperationTraceContext? context)
    {
        var activity = ActivitySourceHolder.StartInternal(GetSpanName(kind));
        if (activity == null)
            return null;

        ApplyContextTags(activity, in context);
        if (context?.ReplicaSync != null)
        {
            _ = activity.SetTag("journal.replica_apply", ActivityTagValues.True);
            _ = ObserveReplicaSyncAsync(context);
        }

        return new OpenTelemetryJournalOperationTraceScope(activity);
    }

    private static void ApplyContextTags(Activity activity, in JournalOperationTraceContext? context)
    {
        if (!activity.IsAllDataRequested)
            return;

        if (context == null)
            return;

        if (!string.IsNullOrEmpty(context.Namespace))
            _ = activity.SetTag("journal.namespace", context.Namespace);
        if (context.PayloadBytes is { } payloadBytes)
            _ = activity.SetTag("journal.bytes_payload", ActivityTagValues.Int32(payloadBytes));
        if (context.BlockBytes is { } blockBytes)
            _ = activity.SetTag("journal.block.total_bytes", ActivityTagValues.Int32(blockBytes));

        _ = activity.SetTag("journal.strict_fsync", ActivityTagValues.Bool(context.ReplicaSync == null));
        if (context.GroupCommitEnabled is { } groupCommitEnabled)
            _ = activity.SetTag("journal.group_commit", ActivityTagValues.Bool(groupCommitEnabled));
    }

    private static string GetSpanName(JournalOperationKind kind) =>
        SpanNames.TryGetValue(kind, out var name) ? name : throw new ArgumentOutOfRangeException(nameof(kind), "Unsupported journal operation kind.");

    private static async Task ObserveReplicaSyncAsync(JournalOperationTraceContext context)
    {
        // The WAL owns completion and failure handling. Observe it without delaying Raft apply.
        var sync = context.ReplicaSync!;
        using var activity = ActivitySourceHolder.StartInternal("journal.replica_sync");
        if (activity == null)
            return;

        if (!string.IsNullOrEmpty(context.Namespace))
            _ = activity.SetTag("journal.namespace", context.Namespace);
        _ = activity.SetTag("journal.strict_fsync", ActivityTagValues.True);
        await sync.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (!sync.IsCompletedSuccessfully)
            _ = activity.SetStatus(ActivityStatusCode.Error);
    }

    [Immutable]
    private sealed class OpenTelemetryJournalOperationTraceScope : IJournalOperationTraceScope
    {
        private readonly Activity _activity;

        internal OpenTelemetryJournalOperationTraceScope(Activity activity)
        {
            _activity = activity;
        }

        public void Dispose() => _activity.Dispose();

        public void SetError() => _ = _activity.SetStatus(ActivityStatusCode.Error);
    }
}
