using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Resume only the missing leg. The applied participant result survives a lost reply.</summary>
internal static class RangeGrantDriver
{
    internal static async Task<bool> AdvanceAsync(CatalogCheckpoint catalog, RangeGrantDecision proof, RangeHandoffDriver.Peers peers, CancellationToken token)
    {
        if (peers.GrantAsync == null || proof.Released != null || catalog.Ranges == null || RangeGrantLedger.Find(catalog.Ranges.Metadata, proof.Intent.Attempt) != proof)
            return false;

        var result = await peers.GrantAsync(proof, token).ConfigureAwait(false);
        if (!Matches(proof, in result))
            return false;

        var command = new RangeCatalogCommand(RangeCatalogAction.Grant, catalog.Revision, Grant: proof.Intent, Result: result);
        var updated = await peers.DecideAsync(
            new CatalogLogCommand(CatalogLogCommand.RangeVersion, catalog.ClusterId, 0, 0, CatalogOperation.Range, null, null, null, Range: command),
            token).ConfigureAwait(false);
        if (updated?.Ranges == null || RangeGrantLedger.Find(updated.Ranges.Metadata, proof.Intent.Attempt) is not { } actual || actual.Intent != proof.Intent ||
            actual.Reservation != proof.Reservation || actual.Aborted != result.Refused)
            return false;

        if (proof.Decision == null)
            return actual.DonorResult == result.Position;

        var position = proof.NextGroup == proof.Intent.Donor ? actual.Released : actual.Credit;
        return position == result.Position;
    }

    internal static bool Matches(RangeGrantDecision proof, in RangeGrantResult result) => proof.Released == null && proof.Intent.Attempt == result.Attempt &&
                                                                                          proof.NextGroup == result.Group && result.Position.IsValid() &&
                                                                                          (proof.Decision == null || result.Refused == proof.Aborted) &&
                                                                                          (proof.DonorResult == null || result.Group != proof.Intent.Donor ||
                                                                                           result.Position.Follows(proof.DonorResult.Value));
}
