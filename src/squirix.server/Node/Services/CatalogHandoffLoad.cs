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
    private Sample _hostPressure;
    private long? _lastHostSample;
    private long? _observedAppends;
    private long _observedAt;

    internal CatalogHandoffLoad(TimeProvider clock)
    {
        _clock = clock;
        _sampleTime = clock.GetTimestamp();
    }

    internal HandoffPressure ObserveGroup(ReplicaGroupCommitter group) => ObserveGroup(group, out _);

    internal Sample ObserveCatalog(ReplicaGroupCommitter group) =>
        new(ObserveGroup(group, out var storage) | ObserveProcess(), storage);

    internal bool JournalBusy(IJournalCoordinator journal) => ObserveJournal(journal, null).Reason != null;

    internal StorageSignal ObserveJournal(IJournalCoordinator journal, string? group)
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

            if (journal.AtHighWater)
                return new StorageSignal(group, "journal-high-water", Appends: count, Blocked: true);

            var latency = journal.RecentAppendLatencyMs;
            var age = _clock.GetElapsedTime(_observedAt, now);
            return latency >= 10 && age < TimeSpan.FromSeconds(1)
                ? new StorageSignal(group, "journal-latency", age.TotalMilliseconds, latency, count)
                : default;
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

    internal Sample ObserveHost(ReplicaGroupCommitters committers, bool refresh)
    {
        lock (_sync)
        {
            var now = _clock.GetTimestamp();
            if (!refresh && _lastHostSample is { } last && _clock.GetElapsedTime(last, now) < TimeSpan.FromMilliseconds(50))
                return _hostPressure;

            var pressure = ObserveProcess();
            StorageSignal first = default;
            foreach (var group in committers.LedCommitters)
            {
                pressure |= ObserveGroup(group, out var storage);
                if (first.Reason == null || (!first.Blocked && storage.Blocked))
                    first = storage;
            }

            _lastHostSample = now;
            _hostPressure = new Sample(pressure, first);
            return _hostPressure;
        }
    }

    private HandoffPressure ObserveGroup(ReplicaGroupCommitter group, out StorageSignal storage)
    {
        var pressure = HandoffPressure.None;
        if (group.Combiner.HasWaiters || group.RunningPipeline?.HasSlowRead == true)
            pressure |= HandoffPressure.Foreground;

        if (group.MemberPressure?.IsAnyFresh() == true)
            pressure |= HandoffPressure.Memory;

        storage = ObserveStorage(group);
        pressure |= storage.Pressure;

        if (group.Election?.ObserveStatus() is { HasMajorityContact: false })
            pressure |= HandoffPressure.Quorum;

        if (group.ReadCoordinator() is { } coordinator)
        {
            if (coordinator.Eligibility is { } members && !members.AllCanCountInWriteQuorum())
            {
                pressure |= members.HasWriteMajority(coordinator.VotingRecord?.Voting)
                    ? HandoffPressure.Backlog
                    : HandoffPressure.Quorum;
            }

            if (coordinator.CommitIndex > group.Applier.AppliedIndex || group.RunningPipeline?.HasFollowerBacklog == true)
                pressure |= HandoffPressure.Backlog;
        }

        return pressure;
    }

    private StorageSignal ObserveStorage(ReplicaGroupCommitter group)
    {
        if (group.AppendProgress().Refused)
            return new StorageSignal(group.GroupId, "append-refused", Blocked: true);

        // A slow append must never mask a full journal on the same host.
        var storage = group.HandoffDurability is IJournalCoordinator journal ? ObserveJournal(journal, group.GroupId) : default;
        return !storage.Blocked && group.LocalAppends.SlowDurability(out var milliseconds, out var latencyMs) is { } reason
            ? new StorageSignal(group.GroupId, reason, milliseconds, latencyMs)
            : storage;
    }

    internal readonly record struct Sample(HandoffPressure Pressure, StorageSignal Storage = default);

    internal readonly record struct StorageSignal(string? Group, string? Reason, double AgeMs = 0, double LatencyMs = 0, long Appends = 0, bool Blocked = false)
    {
        internal HandoffPressure Pressure => this switch
        {
            { Blocked: true } => HandoffPressure.StorageBlocked,
            { Reason: not null } => HandoffPressure.Storage,
            _ => HandoffPressure.None,
        };
    }
}
