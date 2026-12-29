using System;

namespace Squirix.Server.ClusterRuntime.Replication;

/// <summary>One advisory request, bound to the exact catalog intent and retiring data-group tenure.</summary>
/// <param name="GroupId">Replica group identifier.</param>
/// <param name="Source">Retiring leader.</param>
/// <param name="Target">Requested successor.</param>
/// <param name="Term">Term of the retiring leader.</param>
/// <param name="Configuration">Membership configuration for the election.</param>
/// <param name="IntentId">Catalog transfer identifier.</param>
/// <param name="IsPending">Checks whether the catalog still requests this transfer.</param>
internal sealed record RangeVoluntaryTransfer(
    string GroupId,
    string Source,
    string Target,
    ulong Term,
    ulong Configuration,
    Guid IntentId,
    RangeVoluntaryTransfer.Authorize IsPending)
{
    internal delegate bool Authorize(string groupId, string source, string target, ulong term, Guid intentId);

    internal bool Authorized =>
        IntentId != Guid.Empty && !string.Equals(Source, Target, StringComparison.Ordinal) && Configuration != 0 && Term is > 0 and < ulong.MaxValue &&
        IsPending(GroupId, Source, Target, Term, IntentId);

    internal static bool TryRequest(ReplicaGroupState state, RangeVoluntaryTransfer request) => request.Authorized && state.Transfers.TryOffer(request);
}
