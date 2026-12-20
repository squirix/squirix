using System.Runtime.CompilerServices;
using Squirix.Server.Acorin.Layout;
using Squirix.Server.Acorin.Primitives;
using Squirix.Server.Core;

namespace Squirix.Server.Node.App;

/// <summary>Converts between consumer-side cache types and engine slot types at the Acorin boundary.</summary>
internal static class AcorinConversions
{
    internal static SlotKey ToSlot(this CacheKey key) => new(key.Namespace, key.Key);

    internal static CacheKey ToCore(this SlotKey key) => new(key.Namespace, key.Key);

    internal static SlotEntry<T> ToSlot<T>(this NodeCacheEntry<T> entry) =>
        new(entry.Value, entry.Version, entry.ExpiresUtc, entry.Expiration, entry.Tags)
        {
            ReplicaOrigin = ToEntryOrigin(entry.ReplicaOrigin),
            InheritedVersion = ToEntryInherited(entry.InheritedVersion),
        };

    internal static NodeCacheEntry<T> ToCore<T>(this SlotEntry<T> entry) =>
        new(entry.Value, entry.Version, entry.ExpiresUtc, entry.Expiration, entry.Tags)
        {
            ReplicaOrigin = ToCoreOrigin(entry.ReplicaOrigin),
            InheritedVersion = ToCoreInherited(entry.InheritedVersion),
        };

    internal static NodeCacheEntry<T> ToCoreEntry<T>(this CacheEntryRead<T> read) =>
        new(read.Value, read.Version, read.ExpiresUtc, null, read.Tags)
        {
            ReplicaOrigin = ToCoreOrigin(read.ReplicaOrigin),
            InheritedVersion = ToCoreInherited(read.InheritedVersion),
        };

    internal static EntryOrigin ToEntryOrigin(in ReplicaEntryOrigin origin) => new(origin.Group, origin.Index);

    internal static ReplicaEntryOrigin ToCoreOrigin(in EntryOrigin origin) => new(origin.Group, origin.Index);

    internal static EntryInheritedVersion? ToEntryInherited(ReplicaEntryVersion? inherited) =>
        inherited == null ? null : new EntryInheritedVersion(ToEntryOrigin(inherited.Origin));

    internal static ReplicaEntryVersion? ToCoreInherited(EntryInheritedVersion? inherited) =>
        inherited == null ? null : new ReplicaEntryVersion(ToCoreOrigin(inherited.Origin));

    internal static SlotValue ToSlotValue(StoredValue value) => (value.IsReference, value.Kind) switch
    {
        (true, var kind) => SlotValue.FromReference(value.ReferenceValue, Unsafe.BitCast<long, SlotValueKind>(Unsafe.BitCast<StoredValueKind, long>(kind))),
        (false, StoredValueKind.Integer) => SlotValue.FromInteger(value.Integer),
        (false, StoredValueKind.Double) => SlotValue.FromDouble(value.Double),
        _ => SlotValue.FromRaw(value.RawBits().Payload, value.RawBits().Integer),
    };

    internal static StoredValue ToStoredValue(SlotValue value) => (value.IsReference, value.Kind) switch
    {
        (true, var kind) => StoredValue.FromReference(value.ReferenceValue, Unsafe.BitCast<long, StoredValueKind>(Unsafe.BitCast<SlotValueKind, long>(kind))),
        (false, SlotValueKind.Integer) => StoredValue.FromInteger(value.Integer),
        (false, SlotValueKind.Double) => StoredValue.FromDouble(value.Double),
        _ => StoredValue.FromRaw(value.RawBits().Payload, value.RawBits().Integer),
    };

    internal static SlotEntry<SlotValue> ToStoredSlotEntry(NodeCacheEntry<StoredValue> entry) =>
        new(ToSlotValue(entry.Value), entry.Version, entry.ExpiresUtc, entry.Expiration, entry.Tags)
        {
            ReplicaOrigin = ToEntryOrigin(entry.ReplicaOrigin),
            InheritedVersion = ToEntryInherited(entry.InheritedVersion),
        };

    internal static NodeCacheEntry<StoredValue> FromStoredSlotEntry(SlotEntry<SlotValue> entry) => new(
        ToStoredValue(entry.Value),
        entry.Version,
        entry.ExpiresUtc,
        entry.Expiration,
        entry.Tags)
    {
        ReplicaOrigin = ToCoreOrigin(entry.ReplicaOrigin),
        InheritedVersion = ToCoreInherited(entry.InheritedVersion),
    };
}
