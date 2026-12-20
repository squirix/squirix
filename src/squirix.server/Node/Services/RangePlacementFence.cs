using System;
using Squirix.Server.Cluster.Dynamic;

namespace Squirix.Server.Node.Services;

/// <summary>Definite refusal before any WAL append was attempted. The prepared index remains reusable.</summary>
internal sealed class RangePlacementExpiredException : OperationCanceledException
{
    internal RangePlacementExpiredException()
        : base("Placement observation expired before catalog append.")
    {
    }
}

/// <summary>Local freshness evidence for a new plan. Never serialized or required for recovery.</summary>
internal readonly record struct RangePlacementFence(ReplicaLeaderTenure Tenure, CatalogCheckpoint State,
    TimeProvider Clock, long Oldest)
{
    internal RangeReservationLoad? Reservations { get; init; }

    internal static long OldestSample(RangeObservation[] samples)
    {
        long oldest = long.MaxValue;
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

    internal bool Current(ReplicaLeaderTenure? tenure, CatalogCheckpoint? state) =>
        ReferenceEquals(Tenure, tenure) && Tenure.Authorized && !Tenure.Token.IsCancellationRequested &&
        state?.ClusterId == State.ClusterId && state.Revision == State.Revision && Fresh(Clock, Oldest) &&
        (Reservations == null || (state.Ranges?.Metadata.Placement.Pending is { } pending && Reservations.Allows(state, Tenure.Term, pending.Id)));

    internal static bool Fresh(TimeProvider clock, long oldest)
    {
        long now = clock.GetTimestamp();
        return oldest <= now && clock.GetElapsedTime(oldest, now) <= RangeSamplingPolicy.MaximumAge;
    }
}
