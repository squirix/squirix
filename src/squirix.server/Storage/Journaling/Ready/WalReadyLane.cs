using System.Diagnostics.CodeAnalysis;
using System.Threading;

namespace Squirix.Server.Storage.Journaling.Ready;

/// <summary>One producer from take to publish or abort. Only the writer advances the read cursor.</summary>
internal sealed class WalReadyLane
{
    private readonly WalReservation?[] _ring;
    private int _busy;
    private int _read;
    private int _write;

    internal WalReadyLane(int depth, int index)
    {
        Index = index;
        _ring = new WalReservation[depth];
    }

    internal int Index { get; }

    internal bool Blocked(ulong through) => Volatile.Read(ref _ring[_read])?.Dependency > through;

    internal void Exit() => Volatile.Write(ref _busy, 0);

    internal void Publish(WalReservation item)
    {
        Volatile.Write(ref _ring[_write], item);
        _write = (_write + 1) % _ring.Length;
        Exit();
    }

    internal bool TryEnter()
    {
        if (Interlocked.CompareExchange(ref _busy, 1, 0) != 0)
            return false;

        if (Volatile.Read(ref _ring[_write]) == null)
            return true;

        Exit();
        return false;
    }

    internal bool TryRead(ulong through, long readyThrough, [NotNullWhen(true)] out WalReservation? item)
    {
        var head = Volatile.Read(ref _ring[_read]);
        if (head == null || head.Dependency > through || head.ReadyAt > readyThrough)
        {
            item = null;
            return false;
        }

        head.Select();
        Volatile.Write(ref _ring[_read], null);
        _read = (_read + 1) % _ring.Length;
        item = head;
        return true;
    }
}
