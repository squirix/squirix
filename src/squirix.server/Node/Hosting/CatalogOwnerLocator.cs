using System;
using System.Text;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Node.Services;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Hosting;

/// <summary>Resolves a key against the committed slot map and any completed intervals of its current move.</summary>
internal sealed class CatalogOwnerLocator : INodeLocator, ISlotEpochAuthority
{
    private readonly CatalogHostState _catalog;

    internal CatalogOwnerLocator(CatalogHostState catalog)
    {
        _catalog = catalog;
    }

    public string GetOwner(string cacheName, string key) => ResolveOwner(_catalog.Current, cacheName, key);

    public bool ServesAfter(string group, string cache, string key, int slot, ulong epoch)
    {
        if (_catalog.Current is not { Slots: not null, Groups: { } groups } catalog)
            return false;

        var (owner, currentEpoch) = Resolve(catalog, cache, key, slot);
        return currentEpoch > epoch && string.Equals(groups.StorageIdFor(owner), group, StringComparison.Ordinal);
    }

    public bool? IsSourceAssignedLocally(Guid source, ulong decisionIndex) =>
        _catalog.Current is { Groups: { } groups } catalog && catalog.Revision >= decisionIndex
            ? groups.FindPlacement(source)?.IsAssigned(_catalog.LocalNodeId)
            : null;

    public bool IsPublishedSource(Guid source, ulong index, string cache, string key) =>
        _catalog.Current is { } catalog && CoversSourceEffect(catalog, source, index, cache, key);

    public bool HasPublishedActivation(HandoffInterval intent, ulong decisionIndex) =>
        _catalog.Current is { } catalog && CoversActivation(catalog, intent, decisionIndex);

    public bool? CanApplyActivation(HandoffInterval intent, ulong decisionIndex, string cache, string key)
    {
        if (_catalog.Current is not { Slots: not null } catalog || catalog.Revision < decisionIndex)
            return null;

        var move = CatalogTransferLedger.Find(catalog.Transfers, intent.Slot);
        if (move?.Names(intent) == true && move.Batch is { Decision: not null } batch && batch.DecisionIndex == decisionIndex)
            return true;

        // A completed prefix still uses the source epoch until the last interval advances the slot.
        var (owner, epoch) = Resolve(catalog, cache, key, intent.Slot);
        if (epoch > intent.Epoch + 1 || (epoch == intent.Epoch + 1 && owner != intent.Target))
            return false;

        return owner == intent.Target && epoch >= intent.Epoch ? true : null;
    }

    internal static string ResolveOwner(CatalogCheckpoint? current, string cacheName, string key)
    {
        if (current?.Ranges != null)
            return NativeRangeAuthority.TryResolve(current, cacheName, key, out var owner)
                ? owner.Placement.StorageId
                : throw ServerOpContract.NoLeaderAuthority();

        if (current is not { Slots: not null, Groups: { } groups } catalog)
            throw ServerOpContract.NoLeaderAuthority();

        var (group, _) = Resolve(catalog, cacheName, key, RedisHashSlot.GetSlot(key));
        return groups.StorageIdFor(group);
    }

    internal static bool CoversSourceEffect(CatalogCheckpoint catalog, Guid source, ulong index, string cache, string key)
    {
        var claim = CatalogTransferLedger.Find(catalog.Transfers, RedisHashSlot.GetSlot(key));
        if (claim?.Source != source || claim.Batch is not { PublishedActivation: not null, Decision: { } decision } batch ||
            index >= decision.Freeze.Index || batch.PublicationIndex <= batch.DecisionIndex || batch.PublicationIndex > catalog.Revision)
            return false;

        var boundary = HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(key));
        return claim.Cursor?.IsAfter(boundary) != true && batch.Upper?.IsAfter(boundary) != false;
    }

    internal static bool CoversActivation(CatalogCheckpoint catalog, HandoffInterval intent, ulong decisionIndex)
    {
        if (catalog.Revision <= decisionIndex || catalog.Slots == null)
            return false;

        var advertised = catalog.Slots.Find(intent.Slot);
        if (advertised.Epoch > intent.Epoch)
            return advertised.Epoch > intent.Epoch + 1 || advertised.GroupId == intent.Target;

        var move = CatalogTransferLedger.Find(catalog.Transfers, intent.Slot);
        return (move?.Names(intent) == true && move.Batch is { PublishedActivation: not null } batch && batch.DecisionIndex == decisionIndex) ||
               (intent.Upper != null && move?.Cursor is { } cursor && move.ClaimIndex == intent.ClaimIndex &&
               move.Target == intent.Target && move.Source == intent.Source && move.Epoch == intent.Epoch &&
               move.CursorIndex > decisionIndex && HandoffBoundary.Compare(cursor, intent.Upper) >= 0);
    }

    private static (Guid Group, ulong Epoch) Resolve(CatalogCheckpoint catalog, string cache, string key, int slot)
    {
        var advertised = catalog.Slots!.Find(slot);
        var move = CatalogTransferLedger.Find(catalog.Transfers, slot);
        var owner = move?.RoutesToTarget(cache, key) == true ? move.Target : advertised.GroupId;
        return (owner, advertised.Epoch);
    }
}
