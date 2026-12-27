using System;
using System.Runtime.CompilerServices;

namespace Squirix.Server.Acorin.Primitives;

/// <summary>Packs an optional deadline into one word while preserving ticks and DateTimeKind.</summary>
internal static class DeadlineBits
{
    /// <summary>No DateTime has all bits set because its tick count would exceed DateTime.MaxValue.</summary>
    internal const long None = -1;

    internal static DateTime? Decode(long value) => value == None ? null : Unsafe.BitCast<long, DateTime>(value);

    internal static long Encode(DateTime? value) => value is { } date ? Unsafe.BitCast<DateTime, long>(date) : None;
}
