using System;
using System.Text;
using Squirix.Server.Attributes;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Cluster.Dynamic;

/// <summary>The durable catalog cursor and pending interval of a single slot transfer.</summary>
/// <param name="Slot">The slot still advertised at the source.</param>
/// <param name="Source">The currently advertised owner.</param>
/// <param name="Target">The one authorized target.</param>
/// <param name="Epoch">The advertised owner epoch.</param>
/// <param name="ClaimIndex">The committed catalog index assigning the transfer identity.</param>
/// <param name="Cursor">The next lower bound, or negative infinity before the first activation.</param>
/// <param name="CursorIndex">The committed catalog index advancing the cursor.</param>
/// <param name="Batch">The pending or decided immutable interval.</param>
/// <param name="Range">The immutable range reservation this slot belongs to, when claimed together.</param>
[Immutable]
internal sealed record CatalogTransferClaim(
    int Slot,
    Guid Source,
    Guid Target,
    ulong Epoch,
    ulong ClaimIndex,
    HandoffBoundary? Cursor = null,
    ulong CursorIndex = 0,
    CatalogTransferBatch? Batch = null,
    CatalogTransferRange? Range = null)
{
    internal bool RoutesToTarget(string cache, string key)
    {
        // The durable publication extends the served prefix while the original cursor still identifies cleanup.
        var through = Cursor;
        if (Batch is { PublishedActivation: not null } published)
        {
            if (published.Upper == null)
                return true;

            through = published.Upper;
        }

        return through?.IsAfter(HandoffBoundary.FromKey(cache, Encoding.UTF8.GetBytes(key))) == true;
    }

    internal bool Owns(HandoffInterval intent) =>
        Slot == intent.Slot && Source == intent.Source && Target == intent.Target && Epoch == intent.Epoch &&
        ClaimIndex == intent.ClaimIndex && Cursor == intent.Lower;

    internal bool Names(HandoffInterval intent) =>
        Owns(intent) && Batch != null && Batch.AttemptIndex == intent.AttemptIndex && Batch.Upper == intent.Upper;

    internal bool IsValid(CatalogSlotMap slots, CatalogGroupDirectory groups, ulong revision) =>
        HasShape(revision) && groups.HasProof(Source) && groups.HasProof(Target) && Holds(slots);

    internal bool HasShape(ulong revision) =>
        Slot is >= 0 and < RedisHashSlot.Count && Source != Guid.Empty && Target != Guid.Empty && Source != Target &&
        Epoch is > 0 and < ulong.MaxValue && ClaimIndex != 0 && ClaimIndex <= revision &&
        (Cursor == null ? CursorIndex == 0 : CursorIndex > ClaimIndex && CursorIndex <= revision && Cursor.IsValid()) &&
        Batch?.IsValid(Math.Max(ClaimIndex, CursorIndex), revision, Cursor) != false &&
        (Range == null || (Range.IsValid() && Range.Contains(Slot)));

    private bool Holds(CatalogSlotMap slots)
    {
        var current = slots.Find(Slot);
        return current.GroupId == Source && current.Epoch == Epoch;
    }
}
