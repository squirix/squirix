using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>One immutable frozen export view. Revoke the instance on a reseed, pin release or authority change.</summary>
/// <param name="Image">Frozen group image.</param>
/// <param name="Status">Log status at capture.</param>
/// <param name="InventoryThrough">Last position represented in the physical inventory.</param>
/// <param name="OutcomesRebuilt">Whether receipt reconstruction completed.</param>
/// <param name="HasPendingEffects">Whether committed effects still await application.</param>
internal sealed record RangeBatchPin(
    RangeGroupImage Image,
    FollowerLogStatus Status,
    HandoffLogPosition InventoryThrough,
    bool OutcomesRebuilt,
    bool HasPendingEffects)
{
    internal RangeTransferReplay? Replay { get; init; }

    internal bool Covers(RangeTransferRecord freeze, bool allowFloors = false)
    {
        var interval = freeze.Identity;
        if (!OutcomesRebuilt || HasPendingEffects || freeze.Step != RangeTransferStep.Freeze ||
            Image.Cluster != interval.Cluster || Image.Group != interval.Parent.Owner ||
            Image.Configuration != interval.SourceConfiguration || InventoryThrough != Image.Applied ||
!string.Equals(Status.GroupId, Image.Group.ToString("N"), System.StringComparison.Ordinal) || Status.Readiness != FollowerLogReadiness.Ready ||
            Status.MemberState != GroupMemberState.Complete || Status.CommitIndex < Image.Applied.Index ||
            Status.LastAppliedIndex < Image.Applied.Index || Status.CurrentTerm < Image.Applied.Term ||
            Status.VotingConfiguration is not { IsJoint: false } voting || voting.Index != Image.Configuration ||
            !voting.IsAtOrBefore(freeze.Position.Index, freeze.Position.Term))
            return false;

        var replay = Replay ?? Image.Restore();
        if (!replay.Matches(Image))
            return false;

        // Empty decoded buffers need not have the same backing array as the proposed freeze.
        if (!freeze.Chunk.IsEmpty || replay.Latest(interval.Attempt) is not { Step: RangeTransferStep.Freeze } applied ||
            applied != freeze with { Chunk = applied.Chunk } || !replay.Pins(freeze.Position.Index))
            return false;

        foreach (var floor in Image.Floors)
        {
            if (!allowFloors && floor.Start < interval.End && floor.End > interval.Start && floor.Issued >= 0)
                return false;
        }

        foreach (var grant in Image.Grants)
            foreach (var operation in grant.History)
            {
                if (!operation.Settled)
                    return false;
            }

        return true;
    }
}
