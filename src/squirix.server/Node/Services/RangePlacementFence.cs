using System;
using Squirix.Server.ClusterRuntime.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Local freshness evidence for a new plan. Never serialized or required for recovery.</summary>
/// <param name="Tenure">Observed leadership tenure.</param>
/// <param name="State">Catalog state used to plan placement.</param>
/// <param name="Clock">Time source for freshness checks.</param>
/// <param name="Oldest">Timestamp of the oldest observation.</param>
internal readonly record struct RangePlacementFence(ReplicaLeaderTenure Tenure, CatalogCheckpoint State, TimeProvider Clock, long Oldest)
{
    internal RangeReservationLoad? Reservations { get; init; }

    internal static bool Fresh(TimeProvider clock, long oldest)
    {
        var now = clock.GetTimestamp();
        return oldest <= now && clock.GetElapsedTime(oldest, now) <= RangeSamplingPolicy.MaximumAge;
    }

    internal static long? SampleTime(RangeObservation[]? samples) => samples is { Length: > 0 } ? OldestSample(samples) : null;

    internal static long OldestSample(RangeObservation[] samples)
    {
        var oldest = long.MaxValue;
        foreach (var sample in samples)
        {
            oldest = Math.Min(oldest, sample.Demand.Ended);
            if (sample.Storage != null)
            {
                foreach (var item in sample.Storage)
                    oldest = Math.Min(oldest, item.Started);
            }
        }

        return oldest;
    }

    internal bool Current(ReplicaLeaderTenure? tenure, CatalogCheckpoint? state) => ReferenceEquals(Tenure, tenure) && Tenure.Authorized && !Tenure.Token.IsCancellationRequested &&
                                                                                    state?.ClusterId == State.ClusterId && state.Revision == State.Revision &&
                                                                                    Fresh(Clock, Oldest) && (Reservations == null ||
                                                                                                             (state.Ranges?.Metadata.Placement.Pending is { } pending &&
                                                                                                              Reservations.Allows(state, Tenure.Term, pending.Id)));
}
