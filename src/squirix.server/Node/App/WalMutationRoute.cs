using System;
using System.Text;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Storage;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Ready;

namespace Squirix.Server.Node.App;

/// <summary>Reserves a physical lane and conservative space before inspecting the prior cache entry.</summary>
internal sealed class WalMutationRoute
{
    private readonly WalReadyQueue _queue;
    private readonly Func<CacheKey, int> _group;

    internal WalMutationRoute(WalReadyQueue queue, Func<CacheKey, int> group)
    {
        _queue = queue;
        _group = group;
    }

    internal ValueTask<WalReservation> ReserveAsync(CacheKey key, int? entryBound, bool capacity, CancellationToken token) =>
        ReserveAsync(key, entryBound, capacity, null, token);

    internal ValueTask<WalReservation> ReserveAsync(CacheKey key, int? entryBound, bool capacity, int? lane, CancellationToken token)
    {
        var maximum = Math.Min(JournalSegmentLimits.MaxFramePayloadBytes, _queue.SegmentSize - WalReadyQueue.Envelope - WalBlockHeader.Segment.Length);
        var bound = Convert.ToInt32(maximum);
        if (entryBound is { } bytes)
        {
            var victim = capacity && bytes != 0 ? sizeof(ushort) + ushort.MaxValue : 0;
            var keys = checked(Encoding.UTF8.GetByteCount(key.Namespace) + Encoding.UTF8.GetByteCount(key.Key));
            var minimum = checked(BinaryJournalCodec.FixedPrefixSize + keys + bytes);
            if (minimum > maximum)
                throw new JournalCapacityExceededException("WAL request exceeds the configured segment size or record limit.");

            bound = Math.Min(bound, checked(minimum + victim));
        }

        return _queue.TakeAsync(lane ?? _group(key), bound, token);
    }
}
