namespace Squirix.ProtocolModel;

/// <summary>Specifies the evidence required to advance an empty interval through handoff.</summary>
public static class EmptyIntervalTrace
{
    /// <summary>Determines whether an applied source can certify an interval without transferring data.</summary>
    /// <param name="committedFence">Whether the exact fence is committed at the source.</param>
    /// <param name="appliedFence">Whether the source has applied that fence.</param>
    /// <param name="evidence">The presence of records, retained outcomes, or unresolved state blocking a certificate.</param>
    /// <returns>Whether a zero-chunk certificate is safe.</returns>
    public static bool CanCertify(bool committedFence, bool appliedFence, bool evidence) =>
        committedFence && appliedFence && !evidence;

    /// <summary>Determines whether the catalog may authorize activation of the empty interval.</summary>
    /// <param name="sourceCertified">Whether the frozen source has durably certified emptiness.</param>
    /// <param name="matchingTargetReady">Whether the target has durably sealed the same empty interval and fence.</param>
    /// <returns>Whether the catalog can commit the decision.</returns>
    public static bool CanDecide(bool sourceCertified, bool matchingTargetReady) => sourceCertified && matchingTargetReady;

    /// <summary>Determines whether the caller can receive the seal for its original item.</summary>
    /// <param name="proposed">The item's index and term in its original proposal.</param>
    /// <param name="committed">The recovered position of the same item, if committed.</param>
    /// <param name="applied">The position through which the group has applied committed entries.</param>
    /// <returns>The item's durable receipt, or null until there is exact committed and applied evidence.</returns>
    public static (ulong Index, ulong Term)? SealReceipt(
        (ulong Index, ulong Term) proposed, (ulong Index, ulong Term)? committed, ulong applied) =>
        committed == proposed && applied >= proposed.Index ? proposed : null;

    /// <summary>Determines whether a group may serve a key in the interval.</summary>
    /// <param name="frozen">Whether the source has applied the fence.</param>
    /// <param name="published">Whether the catalog has published the applied activation.</param>
    /// <param name="sourceQuorum">Whether the source leader has current quorum authority.</param>
    /// <param name="targetQuorum">Whether the target leader has current quorum authority.</param>
    /// <returns>The source and target's permitted serving states.</returns>
    public static (bool Source, bool Target) Serving(bool frozen, bool published, bool sourceQuorum, bool targetQuorum) =>
        (!frozen && sourceQuorum, frozen && published && targetQuorum);
}
