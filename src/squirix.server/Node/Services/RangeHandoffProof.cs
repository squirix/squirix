using System;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Binds participant positions to one immutable reservation. A Raft term is local to its own group.</summary>
internal static class RangeHandoffProof
{
    internal static RangeTransferIdentity Identity(Guid cluster, RangeChange change)
    {
        if (!change.IsTransfer)
            throw new ArgumentException("Only a transfer has a remote participant.", nameof(change));

        var parent = change.Parents[0];
        return new RangeTransferIdentity(cluster, change.Plan, change.Attempt, parent,
            parent.Start, parent.End, change.Successors[0].Owner, change.SourceConfiguration,
            change.TargetConfiguration, change.After, change.Through);
    }

    internal static RangeDecision? Find(CatalogCheckpoint? state, RangeTransferIdentity identity)
    {
        if (state?.Ranges == null || state.ClusterId != identity.Cluster)
            return null;

        foreach (var item in state.Ranges.Metadata.Decisions)
        {
            if (item.Change.Attempt == identity.Attempt)
                return item.Change.IsTransfer && Identity(state.ClusterId, item.Change) == identity ? item : null;
        }

        return null;
    }

    // A colocated source may have applied retirement before this target follower catches up.
    internal static bool CoversActivation(RangeTransferRecord? source, RangeTransferRecord activation, ulong applied)
    {
        if (activation.Step != RangeTransferStep.Activate || source == null || source.Identity != activation.Identity ||
            source.Freeze != activation.Freeze || applied < source.Position.Index)
            return false;

        return source.Step switch
        {
            RangeTransferStep.Freeze => source.Position == activation.Freeze,
            RangeTransferStep.Retire => source.Position.Follows(activation.Freeze) && source.Publication != null &&
                source.Seal != null && source.Seal == activation.Seal && source.Decision != null && source.Decision == activation.Decision,
            _ => false,
        };
    }

    internal static bool Matches(RangeDecision decision, RangeTransferRecord record, bool proposing)
    {
        if (!decision.Change.IsTransfer || Identity(record.Identity.Cluster, decision.Change) != record.Identity ||
            (proposing && decision.Released != 0))
            return false;

        if (record.Step is RangeTransferStep.Freeze or RangeTransferStep.Chunk or RangeTransferStep.Seal)
        {
            if (decision.Decision == 0)
                return true;
            if (proposing)
                return false;

            return decision.Aborted || (record.Freeze == decision.Barrier && record.Step switch
            {
                RangeTransferStep.Seal => record.Position == decision.Ready && record.Digest == decision.Digest,
                RangeTransferStep.Chunk => decision.Ready!.Value.Follows(record.Position),
                _ => record.Position == decision.Barrier,
            });
        }

        if (decision.Decision == 0 || record.Decision != new HandoffLogPosition(decision.Decision, decision.DecisionTerm))
            return false;
        if (decision.Aborted)
            return record.Step == RangeTransferStep.Abort ||
                (record.Step == RangeTransferStep.ReleaseFence && (decision.Cleanup == null || record.Position == decision.Cleanup));

        if (record.Freeze != decision.Barrier || record.Seal != decision.Ready)
            return false;
        if (record.Step == RangeTransferStep.Activate)
            return record.Digest == decision.Digest && (decision.Applied == null || record.Position == decision.Applied);

        if (decision.Published == 0 || record.Publication != new HandoffLogPosition(decision.Published, decision.PublicationTerm))
            return false;
        return record.Step switch
        {
            RangeTransferStep.Publish => record.Digest == decision.Digest && record.Position.Follows(decision.Applied!.Value),
            RangeTransferStep.Retire => decision.Cleanup == null || record.Position == decision.Cleanup,
            _ => false,
        };
    }
}
