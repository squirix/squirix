using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    internal async Task<bool> CheckSplitAsync(RangeGeometryRecord fence, CancellationToken token)
    {
        var prefix = Volatile.Read(ref _current);
        if (prefix == null || !SameControl(prefix) || fence.Step != RangeGeometryStep.Fence ||
            fence.Change.Successors.Length != 2 || fence.Group != _group || fence.Cluster != _cluster ||
            prefix.ForkReplay().Geometry(fence.Change.Attempt) is not { } actual ||
            actual.Position != fence.Position || actual.Reservation != fence.Reservation ||
            actual.Step != fence.Step || !actual.Change.SameAs(fence.Change))
            throw ServerOpContract.SlotTransferInProgress();

        // The applied fence serializes both scans with every write affecting this parent.
        var separable = await _payload.HasDistinctHashesAsync(fence.Change.Successors[0], fence.Position.Index, token).ConfigureAwait(false) &&
            await _payload.HasDistinctHashesAsync(fence.Change.Successors[1], fence.Position.Index, token).ConfigureAwait(false);
        return !SameControl(prefix)
            ? throw ServerOpContract.SlotTransferInProgress()
            : separable;
    }
}
