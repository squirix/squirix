using Squirix.Transport.Wire;

namespace Squirix.Server.Clustering;

public sealed partial class KeyRange
{
    internal KeyRange(in RangeRoute route)
    {
        RangeId = route.Id;
        StartInclusive = route.Start;
        EndExclusive = route.End;
        OwnerGroupId = route.Owner;
        OwnershipEpoch = route.Epoch;
    }
}
