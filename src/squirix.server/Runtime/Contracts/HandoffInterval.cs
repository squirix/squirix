using System;
using System.Text;
using Squirix.Server.Attributes;
using Squirix.Transport.Wire;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>The immutable authority grant for a single interval of a slot migration.</summary>
/// <param name="Slot">The affected Redis slot.</param>
/// <param name="Source">The group responsible for serving the interval before the freeze.</param>
/// <param name="Target">The only group allowed to activate this interval.</param>
/// <param name="Epoch">The source ownership epoch.</param>
/// <param name="ClaimIndex">The catalog index claiming the slot.</param>
/// <param name="AttemptIndex">The catalog index fixing the interval and allocating the attempt.</param>
/// <param name="Lower">The inclusive lower bound, or negative infinity when null.</param>
/// <param name="Upper">The exclusive upper bound, or positive infinity when null.</param>
[Immutable]
internal sealed record HandoffInterval(
    int Slot,
    Guid Source,
    Guid Target,
    ulong Epoch,
    ulong ClaimIndex,
    ulong AttemptIndex,
    HandoffBoundary? Lower,
    HandoffBoundary? Upper)
{
    internal static bool Contains(HandoffInterval interval, string cache, ReadOnlySpan<byte> key)
    {
        if (RedisHashSlot.GetSlot(key) != interval.Slot)
            return false;

        var boundary = new HandoffBoundary(Convert.ToHexStringLower(Encoding.UTF8.GetBytes(cache)), Convert.ToHexStringLower(key));
        return interval.Lower?.IsAfter(boundary) != true && interval.Upper?.IsAfter(boundary) != false;
    }

    internal bool IsValid() => Slot is >= 0 and < RedisHashSlot.Count && Source != Guid.Empty && Target != Guid.Empty &&
        Source != Target && Epoch is > 0 and < ulong.MaxValue && ClaimIndex != 0 && AttemptIndex > ClaimIndex &&
        Lower?.IsValid() != false && (Upper == null || (Upper.IsValid() && Upper.IsAfter(Lower)));
}
