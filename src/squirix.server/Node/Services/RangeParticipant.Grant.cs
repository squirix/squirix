using System.IO;
using System.Threading;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

internal sealed partial class RangeParticipant
{
    internal bool CurrentGrant(RangeGrantDecision proof, RangeServingPrefix prefix)
    {
        if (Volatile.Read(ref _applying) || !ReferenceEquals(prefix, Volatile.Read(ref _current)) ||
            proof.Released != null || _catalog() is not { Ranges: { } ranges } state || state.ClusterId != _cluster ||
            RangeGroupLifecycle.IsRetired(state, _group) ||
            RangeGrantLedger.Find(ranges.Metadata, proof.Intent.Attempt) != proof ||
            !RangeGrantEffects.MatchesCatalog(prefix.Image, state))
            return false;

        foreach (var change in ranges.Metadata.Decisions)
        {
            if (change.Released == 0 && (change.Change.Parents[0].Owner == _group ||
                change.Change.Successors[0].Owner == _group))
                return false;
        }

        return true;
    }

    internal RangeServingPrefix ApplyGrant(RangeGrantRecord item, bool recovering = false)
    {
        Volatile.Write(ref _applying, true);
        if (item.Cluster != _cluster || item.Group != _group || _current is not { } current)
            throw new InvalidDataException("Foreign grant participant.");

        var state = _catalog();
        if (state?.Ranges == null || state.ClusterId != _cluster ||
            RangeGrantLedger.Find(state.Ranges.Metadata, item.Proof.Intent.Attempt) is not { } known ||
            (item.Proof.Decision != null && known.Decision == null) ||
            (item.Proof.Credit != null && known.Credit == null))
            throw new ReplicaUnseededException("Waiting for the grant reservation and catalog decision.");

        // Replay can see a later catalog. Compare the exact predecessor facts used by this step.
        var proof = item.Proof;
        if (known.Intent != proof.Intent || known.Reservation != proof.Reservation ||
            (proof.Decision != null && (proof.Decision != known.Decision || proof.DonorResult != known.DonorResult || proof.Aborted != known.Aborted)) ||
            (proof.Credit != null && (proof.Credit != known.Credit || proof.CreditedAt != known.CreditedAt)))
            throw new InvalidDataException("Grant entry disagrees with its catalog predecessor.");

        var next = RangeGrantEffects.Apply(current, item);
        if (!RangeGrantEffects.MatchesCatalog(next.Image, state))
            throw new InvalidDataException("Grant history contradicts the catalog.");

        Volatile.Write(ref _current, next);
        if (!recovering)
            Volatile.Write(ref _applying, false);
        return next;
    }
}
