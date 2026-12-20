using System;

namespace Squirix.Server.Cluster.Replication;

/// <summary>One advisory request, bound to the exact catalog intent and retiring data-group tenure.</summary>
internal sealed record RangeVoluntaryTransfer(
    string GroupId, string Source, string Target, ulong Term, ulong Configuration, Guid IntentId,
    RangeVoluntaryTransfer.Authorize IsPending)
{
    internal delegate bool Authorize(string groupId, string source, string target, ulong term, Guid intentId);

    internal bool Authorized => IntentId != Guid.Empty && Source != Target && Configuration != 0 &&
        Term is > 0 and < ulong.MaxValue && IsPending(GroupId, Source, Target, Term, IntentId);

    internal static bool TryRequest(
        ReplicaGroupState state, string groupId, string source, string target, ulong term, ulong configurationIndex,
        Guid intentId, Authorize authorize)
    {
        var request = new RangeVoluntaryTransfer(groupId, source, target, term, configurationIndex, intentId, authorize);
        return request.Authorized && state.Transfers.TryOffer(request);
    }
}
