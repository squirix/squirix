using System;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Tunes new intervals and background I/O within separate bounds.</summary>
internal sealed class CatalogHandoffThrottle
{
    internal const int MinimumKeys = 16;
    internal const int MinimumBytes = HandoffFields.ImageChunkBytes;
    internal const int MaximumBytes = ReplicaTransferOptions.EntryBatchTargetBytes;

    private const int MaximumReadAhead = 3;

    private static readonly TimeSpan PressureInterval = TimeSpan.FromMilliseconds(200);

    private readonly TimeProvider _clock;
    private readonly Admission _admission;
    private LimitController _concurrency;
    private LimitController _keys;
    private LimitController _bytes;
    private LimitController _readAhead;

    internal CatalogHandoffThrottle(int maximum, TimeProvider clock)
    {
        _clock = clock;
        _admission = new Admission(clock);
        var now = clock.GetTimestamp();
        _concurrency = new LimitController(Math.Min(1, maximum), Math.Min(1, maximum), maximum, 1, now);
        _keys = new LimitController(HandoffFields.MaximumPlannedKeys, MinimumKeys, HandoffFields.MaximumPlannedKeys, MinimumKeys, now);
        _bytes = new LimitController(MaximumBytes, MinimumBytes, MaximumBytes, 1024 * 1024, now);
        _readAhead = new LimitController(MaximumReadAhead, 1, MaximumReadAhead, 1, now);
    }

    internal int Limit => _concurrency.Value;

    internal int DrainLimit => Math.Max(1, Limit);

    internal int KeyBudget => _keys.Value;

    internal int ByteBudget => _bytes.Value;

    internal int ReadAhead => _readAhead.Value;

    internal bool CanPrecopy { get; private set; }

    internal bool CanStart => Limit != 0 && _admission.CanStart;

    internal void Started() => _admission.Started();

    internal void Observe(bool progress, HandoffPressure pressure)
    {
        var now = _clock.GetTimestamp();
        _concurrency.Update(_clock, now, progress, pressure != HandoffPressure.None);
        Update(ref _keys, HandoffPressure.Foreground | HandoffPressure.Cpu);
        Update(ref _bytes, HandoffPressure.Storage | HandoffPressure.StorageBlocked | HandoffPressure.Memory);
        Update(ref _readAhead, HandoffPressure.Quorum | HandoffPressure.Backlog | HandoffPressure.Storage | HandoffPressure.StorageBlocked | HandoffPressure.Memory);
        _admission.Observe(pressure);
        CanPrecopy = Limit != 0 && pressure == HandoffPressure.None &&
            !_bytes.IsCooling(_clock, now) && !_keys.IsCooling(_clock, now) && !_readAhead.IsCooling(_clock, now);
        return;

        void Update(ref LimitController limit, HandoffPressure signals)
        {
            limit.Update(_clock, now, progress, (pressure & signals) != HandoffPressure.None);
        }
    }

    private struct LimitController
    {
        private readonly int _minimum;
        private readonly int _maximum;
        private readonly int _increase;
        private long _changed;
        private bool _cooling;

        internal LimitController(int initial, int minimum, int maximum, int increase, long now)
        {
            Value = initial;
            _minimum = minimum;
            _maximum = maximum;
            _increase = increase;
            _changed = now;
        }

        internal int Value { get; private set; }

        internal readonly bool IsCooling(TimeProvider clock, long now) => _cooling && clock.GetElapsedTime(_changed, now) < TimeSpan.FromSeconds(3);

        internal void Update(TimeProvider clock, long now, bool progress, bool pressured)
        {
            if (pressured)
            {
                if (!_cooling || clock.GetElapsedTime(_changed, now) >= PressureInterval)
                {
                    Value = Math.Max(_minimum, Value / 2);
                    _changed = now;
                    _cooling = true;
                }

                return;
            }

            if (progress && !IsCooling(clock, now) && clock.GetElapsedTime(_changed, now) >= TimeSpan.FromSeconds(1))
            {
                Value = Math.Min(_maximum, Value + _increase);
                _changed = now;
                _cooling = false;
            }
        }
    }

    /// <summary>Accessed under the owner's gate. Only a granted turn spends the interval, never another slow sample.</summary>
    internal sealed class Admission
    {
        private const HandoffPressure Soft = HandoffPressure.Cpu | HandoffPressure.Storage | HandoffPressure.Foreground | HandoffPressure.Backlog;
        private readonly TimeProvider _clock;
        private long? _last;
        private HandoffPressure _pressure;

        internal Admission(TimeProvider clock)
        {
            _clock = clock;
        }

        internal bool CanStart => _pressure == HandoffPressure.None ||
            (!Blocked(_pressure) && _last is { } last && _clock.GetElapsedTime(last) >= PressureInterval);

        internal static bool Blocked(HandoffPressure pressure) => (pressure & ~Soft) != HandoffPressure.None;

        internal void Observe(HandoffPressure pressure)
        {
            _pressure = pressure;
            if (pressure != HandoffPressure.None)
                _last ??= _clock.GetTimestamp();
        }

        internal void Started() => _last = _pressure == HandoffPressure.None ? null : _clock.GetTimestamp();
    }
}
