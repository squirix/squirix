using System.Threading;

namespace Squirix.Networking.Scurry;

/// <summary>Arbitrates reply, cancellation and timeout when a correlation slot is reused.</summary>
internal static class BinaryCallLifetime
{
    private const long Completed = -1;

    internal static long ReadExpiry(in long expires) => Volatile.Read(in expires);

    internal static bool IsCompleted(in long expires) => ReadExpiry(in expires) == Completed;

    internal static void Start(ref long expires, long deadline) => Volatile.Write(ref expires, deadline);

    internal static bool TryComplete(ref long expires) => Interlocked.Exchange(ref expires, Completed) != Completed;

    /// <summary>Claims an expired call only if its originally observed deadline still matches.</summary>
    /// <param name="expires">The deadline stored by the pending call.</param>
    /// <param name="observed">The monotonic timestamp captured by the alarm.</param>
    /// <returns>True if this sweep claimed the call.</returns>
    internal static bool TryExpire(ref long expires, long observed) =>
        observed > 0 && Interlocked.CompareExchange(ref expires, Completed, observed) == observed;
}
