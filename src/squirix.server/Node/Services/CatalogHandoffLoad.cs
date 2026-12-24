using System;
using System.Diagnostics;
using System.Threading;
using Squirix.Server.Storage.Journaling.Abstractions;

namespace Squirix.Server.Node.Services;

/// <summary>Sampled information for scheduling only. The Raft participants decide authority independently.</summary>
internal sealed class CatalogHandoffLoad
{
    private readonly Lock _sync = new();
    private readonly TimeProvider _clock;
    private TimeSpan? _processorTime;
    private long _sampleTime;
    private HandoffPressure _processPressure;
    private HandoffPressure _hostPressure;
    private long? _lastHostSample;
    private long? _observedAppends;
    private long _observedAt;

    internal CatalogHandoffLoad(TimeProvider clock)
    {
        _clock = clock;
        _sampleTime = clock.GetTimestamp();
    }

    internal HandoffPressure ObserveGroup(ReplicaGroupCommitter group)
    {
        var pressure = HandoffPressure.None;
        if (group.Combiner.HasWaiters || group.RunningPipeline?.HasSlowRead == true)
            pressure |= HandoffPressure.Foreground;

        if (group.MemberPressure?.IsAnyFresh() == true)
            pressure |= HandoffPressure.Memory;

        if (group.AppendProgress().Refused || group.LocalAppends.HasSlowDurability ||
            (group.HandoffDurability is IJournalCoordinator journal && JournalBusy(journal)))
            pressure |= HandoffPressure.Storage;

        if (group.Election?.ObserveStatus() is { HasMajorityContact: false } ||
            (group.ReadCoordinator() is { } coordinator &&
            (coordinator.CommitIndex > group.Applier.AppliedIndex ||
             coordinator.Eligibility?.AllCanCountInWriteQuorum() == false ||
             group.RunningPipeline?.HasFollowerBacklog == true)))
            pressure |= HandoffPressure.Quorum;

        return pressure;
    }

    internal bool JournalBusy(IJournalCoordinator journal)
    {
        // All groups on this host share one journal. Its latency average only changes on append.
        // Repeated observations of the same sample must not block the next split indefinitely.
        lock (_sync)
        {
            var count = journal.AppendedOps;
            var now = _clock.GetTimestamp();
            if (_observedAppends != count)
            {
                _observedAppends = count;
                _observedAt = now;
            }

            return journal.AtHighWater ||
                   (journal.RecentAppendLatencyMs >= 10 && _clock.GetElapsedTime(_observedAt, now) < TimeSpan.FromSeconds(1));
        }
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
            var now = _clock.GetTimestamp();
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
}
