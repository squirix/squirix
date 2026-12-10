using System;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Adapts new rebalance work to retry and member pressure without canceling committed intervals.</summary>
internal sealed class CatalogHandoffThrottle
{
    private static readonly TimeSpan RampDelay = TimeSpan.FromSeconds(1);
    private static readonly TimeSpan Cooldown = TimeSpan.FromSeconds(3);

    private readonly int _maximum;
    private readonly TimeProvider _clock;
    private long _lastChange;
    private TimeSpan _hold;

    internal CatalogHandoffThrottle(int maximum, TimeProvider clock)
    {
        _maximum = maximum;
        _clock = clock;
        _lastChange = clock.GetTimestamp();
        _hold = RampDelay;
        Limit = maximum == 0 ? 0 : 1;
    }

    internal int Limit { get; private set; }

    internal int KeyBudget => _hold == Cooldown ? HandoffFields.MaximumPlannedKeys / 4 : HandoffFields.MaximumPlannedKeys;

    internal int ReadAhead => _hold == Cooldown ? 1 : CatalogHandoffChunkWindow.ReadAhead;

    internal void Observe(bool progress, bool pressured)
    {
        if (_maximum == 0)
            return;

        var now = _clock.GetTimestamp();
        if (pressured)
        {
            Limit = Math.Max(1, Limit / 2);
            _lastChange = now;
            _hold = Cooldown;
            return;
        }

        if (!progress || _clock.GetElapsedTime(_lastChange, now) < _hold)
            return;

        Limit = Math.Min(_maximum, Limit + 1);
        _lastChange = now;
        _hold = RampDelay;
    }
}
