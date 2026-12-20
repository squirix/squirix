using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Core;
using Squirix.Server.Errors;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeTransferPayload
{
    // This is a hint only. The reserved interval still needs a committed freeze and a verified export.
    internal Task<RangeBatchFrontier> PlanBatchAsync(
        RangeTransferIdentity id, RangeGroupImage image, int maximumKeys, int byteBudget, CancellationToken token) =>
        RangeBatchFrontier.PlanAsync(_inventory, id, image.Receipts, key =>
        {
            var entry = _raw.GetEntryRaw(new CacheKey(key.Namespace, key.Key), token);
            if (entry == null || !entry.ReplicaOrigin.IsKnown || entry.ReplicaOrigin.Group != image.Group ||
                entry.ReplicaOrigin.Index > image.Applied.Index)
                throw ServerOpContract.SlotTransferInProgress();

            return PreparedJournalEntryBase.MeasureEncodedLength(entry);
        }, token, maximumKeys, byteBudget);
}
