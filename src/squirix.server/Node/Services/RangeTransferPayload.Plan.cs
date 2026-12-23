using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Journaling;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeTransferPayload
{
    /// <summary>This is a hint only. The reserved interval still needs a committed freeze and a verified export.</summary>
    /// <param name="id">The identifier for this operation.</param>
    /// <param name="image">The range image.</param>
    /// <param name="maximumKeys">The maximum number of keys in a batch.</param>
    /// <param name="byteBudget">The maximum encoded batch size in bytes.</param>
    /// <param name="token">Cancels the asynchronous operation.</param>
    /// <returns>The planned end of the batch.</returns>
    internal Task<RangeBatchFrontier> PlanBatchAsync(
        RangeTransferIdentity id, RangeGroupImage image, int maximumKeys, int byteBudget, CancellationToken token) =>
        RangeBatchFrontier.PlanAsync(
            _inventory,
            id,
            image.Receipts,
            key =>
            {
                var entry = _raw.GetEntryRaw(key, token);
                return entry?.ReplicaOrigin.IsKnown != true || entry.ReplicaOrigin.Group != image.Group ||
                    entry.ReplicaOrigin.Index > image.Applied.Index
                        ? throw ServerOpContract.SlotTransferInProgress()
                        : PreparedJournalEntryBase.MeasureEncodedLength(entry);
            },
            token,
            maximumKeys,
            byteBudget);
}
