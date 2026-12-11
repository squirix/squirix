using System.Threading;

namespace Squirix.Networking.Scurry;

/// <summary>Arbitrates admission on a connection against closing it after its last live call times out.</summary>
internal static class BinaryConnectionLifetime
{
    internal static bool IsOpen(in int state) => Volatile.Read(in state) >= 0;

    internal static bool TryEnter(ref int state)
    {
        var current = Volatile.Read(ref state);
        while (current >= 0)
        {
            var observed = Interlocked.CompareExchange(ref state, current + 1, current);
            if (current == observed)
                return true;
            current = observed;
        }

        return false;
    }

    internal static void Leave(ref int state) => Interlocked.Decrement(ref state);

    internal static bool TryCloseIfIdle(ref int state) => Interlocked.CompareExchange(ref state, int.MinValue, 0) == 0;

    internal static bool TryClose(ref int state) => Interlocked.Or(ref state, int.MinValue) >= 0;
}
