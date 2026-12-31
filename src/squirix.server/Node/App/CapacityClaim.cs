using Squirix.Server.Attributes;
using Squirix.Server.Core;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Ready;
using Squirix.Server.Threading;

namespace Squirix.Server.Node.App;

/// <summary>Owns the policy decision and both publication domains through durable apply.</summary>
[Mutable]
internal sealed class CapacityClaim
{
    private CapacityClaim(ICapacityPolicy policy, bool insert)
    {
        Policy = policy;
        Insert = insert;
    }

    internal ICapacityPolicy Policy { get; }

    internal bool Insert { get; }

    internal CacheKey? Victim { get; set; }

    internal KeyedAsyncLock<string>.Lease Selection { get; set; }

    internal KeyedAsyncLock<CacheKey>.Lease First { get; set; }

    internal KeyedAsyncLock<CacheKey>.Lease Second { get; set; }

    internal CapacityReservations? SlotOwner { get; set; }

    internal static CapacityClaim? Create(ICapacityPolicy? policy, bool insert) => policy == null ? null : new CapacityClaim(policy, insert);

    internal static void PublishPut(WalReservation reservation, CacheKey key, in JournalPutPayload payload, CapacityClaim? capacity)
    {
        if (capacity?.Victim is { } victim)
            reservation.PublishPutWithEviction(key, in payload, victim.Key);
        else
            reservation.PublishPut(key, in payload);
    }

    internal void Release()
    {
        SlotOwner?.ReturnSlot(First.Key.Namespace);
        Second.Dispose();
        First.Dispose();
        Selection.Dispose();
    }
}
