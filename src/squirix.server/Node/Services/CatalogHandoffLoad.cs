using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Sampled information for scheduling only. The Raft participants decide authority independently.</summary>
internal sealed class CatalogHandoffLoad
{
    private readonly Lock _sync = new();
    private readonly TimeProvider _clock;
    private readonly ReplicaLogCompactionPolicy _retention;
    private TimeSpan? _processorTime;
    private long _sampleTime;
    private HandoffPressure _processPressure;
    private HandoffPressure _hostPressure;
    private long? _lastHostSample;
    private int _speculative;

    internal CatalogHandoffLoad(TimeProvider clock, in ReplicaLogCompactionPolicy retention)
    {
        _clock = clock;
        _retention = retention;
        _sampleTime = clock.GetTimestamp();
    }

    internal static HandoffPressure ObserveGroup(ReplicaGroupCommitter group)
    {
        var pressure = HandoffPressure.None;
        if (group.Combiner.HasWaiters || group.RunningPipeline?.HasSlowRead == true)
            pressure |= HandoffPressure.Foreground;

        if (group.MemberPressure?.IsAnyFresh() == true)
            pressure |= HandoffPressure.Memory;

        if (group.AppendProgress().Refused || group.LocalAppends.HasSlowDurability ||
            (group.HandoffDurability is IJournalCoordinator journal && (journal.AtHighWater || journal.RecentAppendLatencyMs >= 10)))
            pressure |= HandoffPressure.Storage;

        if (group.Election?.ObserveStatus() is { HasMajorityContact: false } ||
            (group.ReadCoordinator() is { } coordinator &&
            (coordinator.CommitIndex > group.Applier.AppliedIndex ||
             coordinator.Eligibility?.AllCanCountInWriteQuorum() == false ||
             group.RunningPipeline?.HasFollowerBacklog == true)))
            pressure |= HandoffPressure.Quorum;

        return pressure;
    }

    internal HandoffPressure ObserveProcess()
    {
        lock (_sync)
        {
            var now = _clock.GetTimestamp();
            var elapsed = _clock.GetElapsedTime(_sampleTime, now);
            if (elapsed < TimeSpan.FromMilliseconds(250))
                return _processPressure;

            using var process = Process.GetCurrentProcess();
            var cpu = process.TotalProcessorTime;
            var memory = GC.GetGCMemoryInfo();
            var highMemory = memory.HighMemoryLoadThresholdBytes > 0 && memory.MemoryLoadBytes >= memory.HighMemoryLoadThresholdBytes;
            _processPressure = highMemory ? HandoffPressure.Memory : HandoffPressure.None;
            if (_processorTime is { } previous && (cpu - previous).TotalMilliseconds >= elapsed.TotalMilliseconds * Environment.ProcessorCount * 0.8)
                _processPressure |= HandoffPressure.Cpu;

            _sampleTime = now;
            _processorTime = cpu;
            return _processPressure;
        }
    }

    internal HandoffPressure ObserveHost(ReplicaGroupCommitters committers)
    {
        lock (_sync)
        {
            long now = _clock.GetTimestamp();
            if (_lastHostSample is { } last && _clock.GetElapsedTime(last, now) < TimeSpan.FromMilliseconds(50))
                return _hostPressure;

            var pressure = ObserveProcess();
            foreach (var group in committers.LedCommitters)
                pressure |= ObserveGroup(group);
            _lastHostSample = now;
            _hostPressure = pressure;
            return pressure;
        }
    }

    internal async Task<HandoffPeerReceipt?> PlanAsync(
        ReplicaGroupCommitter local, IFollowerLog log, HandoffPeerRequest request, CancellationToken token)
    {
        var pressure = CatalogHandoffLoad.ObserveGroup(local) | ObserveProcess();
        if ((pressure & HandoffPressure.Foreground) != HandoffPressure.None || !TryStartSpeculative())
            return null;

        try
        {
            var keys = request.Sequence == 0 ? HandoffFields.MaximumPlannedKeys : request.Sequence;
            var bytes = request.PlanningBytes == 0 ? CatalogHandoffThrottle.MaximumBytes : request.PlanningBytes;
            if ((pressure & HandoffPressure.Cpu) != HandoffPressure.None)
                keys = Math.Min(keys, CatalogHandoffThrottle.MinimumKeys);

            var retention = await log.GetRetentionAsync(token).ConfigureAwait(false);
            if ((pressure & (HandoffPressure.Storage | HandoffPressure.Memory)) != HandoffPressure.None || _retention.IsPastRetentionLimit(in retention))
                bytes = Math.Min(bytes, CatalogHandoffThrottle.MinimumBytes);

            var upper = await local.SourceImageCopy!.PlanUpperAsync(log, request.Intent, token, keys, bytes).ConfigureAwait(false);
            return new HandoffPeerReceipt { Boundary = upper };
        }
        finally
        {
            EndSpeculative();
        }
    }

    internal async Task<ReplicaTargetStageState?> PrecopyAsync(
        ReplicaGroupCommitter local, IFollowerLog log, HandoffPeerRequest request, CancellationToken token)
    {
        var prior = local.Applier.SourceAuthority?.Read(request.Intent.Slot)?.Frozen;
        if (prior != null || (CatalogHandoffLoad.ObserveGroup(local) | ObserveProcess()) != HandoffPressure.None || !TryStartSpeculative())
            return null;

        try
        {
            var retention = await log.GetRetentionAsync(token).ConfigureAwait(false);
            return _retention.IsReachedBy(in retention) || _retention.IsPastRetentionLimit(in retention)
                ? null
                : await local.SourceImageCopy!.PrecopyAsync(local, request.Cluster, request.Intent, token).ConfigureAwait(false);
        }
        finally
        {
            EndSpeculative();
        }
    }

    internal async Task<ReplicaTargetStageState?> StagePrecopyAsync(
        ReplicaGroupCommitter local, ReplicaTargetStageRecord command, CancellationToken token)
    {
        if ((CatalogHandoffLoad.ObserveGroup(local) | ObserveProcess()) != HandoffPressure.None || !TryStartSpeculative())
            return null;

        try
        {
            return await local.CommitTargetStageAsync(command, token).ConfigureAwait(false);
        }
        finally
        {
            EndSpeculative();
        }
    }

    private bool TryStartSpeculative() => Interlocked.CompareExchange(ref _speculative, 1, 0) == 0;

    private void EndSpeculative() => Volatile.Write(ref _speculative, 0);
}
