using System;

namespace Squirix.Server.Acorin;

/// <summary>Overflow-safe date arithmetic for Acorin engine timestamps.</summary>
internal static class EngineDateTime
{
    internal static DateTime SaturatedAdd(DateTime value, TimeSpan delta)
    {
        var exceedsMax = delta > TimeSpan.Zero && delta > DateTime.MaxValue - value;
        var exceedsMin = delta < TimeSpan.Zero && delta < DateTime.MinValue - value;
        return (exceedsMax, exceedsMin) switch
        {
            (true, _) => DateTime.MaxValue,
            (false, true) => DateTime.MinValue,
            (false, false) => value.Add(delta),
        };
    }
}
