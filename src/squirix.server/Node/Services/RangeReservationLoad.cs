using System;
using System.Threading;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>One local, expiring verdict for the next unreserved batch. No sample grants ownership.</summary>
internal sealed class RangeReservationLoad
{
    private readonly TimeProvider _clock;
    private Permit? _permit;

    internal RangeReservationLoad(TimeProvider clock) => _clock = clock;

    internal CatalogLogCommand? Observe(CatalogCheckpoint state, ulong term, RangeObservation[]? samples)
    {
        Volatile.Write(ref _permit, null);
        if (samples is not { Length: > 0 } || term == 0 ||
            state.Ranges?.Metadata.Placement.Pending is not { } intent)
            return null;

        if (RangePlacementProgress.Resolve(state, intent, out _) == RangePlacementProgress.Step.Transfer)
        {
            var useful = RangePlacementRangeDriver.StillUseful(state, intent, samples, _clock);
            if (useful != true)
                return useful == false ? RangePlacementRangeDriver.Withdraw(state, intent) : null;
        }

        if (RangePlacementAdmission.CheckBatch(state, intent, samples, _clock) == RangePlacementAdmission.Veto.None)
            Volatile.Write(ref _permit, new Permit(state.ClusterId, state.Revision, term, intent.Id, RangePlacementFence.OldestSample(samples)));
        return null;
    }

    internal bool Allows(CatalogCheckpoint state, ulong term, Guid plan) =>
        ManualContinuation(state, plan) ||
        Volatile.Read(ref _permit) is { } permit && permit.Cluster == state.ClusterId && permit.Revision == state.Revision &&
        permit.Term == term && permit.Plan == plan && RangePlacementFence.Fresh(_clock, permit.Oldest);

    internal RangePlacementFence? Fence(CatalogCheckpoint state, ReplicaLeaderTenure tenure, Guid plan)
    {
        if (ManualContinuation(state, plan))
            return null;
        if (Volatile.Read(ref _permit) is not { } permit || !Allows(state, tenure.Term, plan))
            throw new RangePlacementExpiredException();
        return new RangePlacementFence(tenure, state, _clock, permit.Oldest) { Reservations = this };
    }

    // A published manual prefix has no advisory intent or cost estimate. Only its exact suffix
    // may proceed, still subject to the batch ledger, capacity limits and local pressure.
    private static bool ManualContinuation(CatalogCheckpoint state, Guid plan)
    {
        if (state.Ranges is not { } ranges || ranges.Metadata.Placement.Pending?.Id == plan)
            return false;
        foreach (var overlay in ranges.Metadata.Overlays)
        {
            if (overlay.Plan == plan)
                return true;
        }

        return false;
    }

    private sealed record Permit(Guid Cluster, ulong Revision, ulong Term, Guid Plan, long Oldest);
}
