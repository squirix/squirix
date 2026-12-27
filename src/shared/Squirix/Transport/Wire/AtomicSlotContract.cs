namespace Squirix.Transport.Wire;

/// <summary>Protocol bounds and cross-slot refusal detail shared by client and server.</summary>
internal static class AtomicSlotContract
{
    internal const string CrossSlotDetail = "Atomic operations require all keys to be in one stable routing interval.";
    internal const int MaximumKeys = 32;
}
