using System;
using Squirix.Networking.Scurry;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>Binds participant positions to one immutable reservation. A Raft term is local to its own group.</summary>
internal static class RangeHandoffProof
{
    /// <summary>A colocated source may have applied retirement before this target follower catches up.</summary>
    /// <param name="source">The source of the operation.</param>
    /// <param name="activation">The target activation record.</param>
    /// <param name="applied">The applied log position.</param>
    /// <returns>Whether the retained proof covers the activation.</returns>
    internal static bool CoversActivation(RangeTransferRecord? source, RangeTransferRecord activation, ulong applied)
    {
        return activation.Step == RangeTransferStep.Activate && source != null && source.Identity == activation.Identity && source.Freeze == activation.Freeze &&
               applied >= source.Position.Index && source.Step switch
               {
                   RangeTransferStep.Freeze => source.Position == activation.Freeze,
                   RangeTransferStep.Retire => source.Position.Follows(activation.Freeze) && source is { Publication: not null, Seal: not null } &&
                                               source.Seal == activation.Seal && source.Decision != null && source.Decision == activation.Decision,
                   _ => false,
               };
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

    internal static RangeTransferIdentity Identity(Guid cluster, RangeChange change)
    {
        if (!change.IsTransfer)
            throw new ArgumentException("Only a transfer has a remote participant.", nameof(change));

        var parent = change.Parents[0];
        return new RangeTransferIdentity(
            cluster,
            change.Plan,
            change.Attempt,
            parent,
            change.Destination.Start,
            parent.End,
            change.Destination.Owner,
            change.SourceConfiguration,
            change.TargetConfiguration,
            change.After,
            change.Through);
    }

    internal static bool Matches(RangeDecision decision, RangeTransferRecord record, bool proposing)
    {
        if (!decision.Change.IsTransfer || Identity(record.Identity.Cluster, decision.Change) != record.Identity || (proposing && decision.Released != 0))
            return false;

        if (record.Step is RangeTransferStep.Freeze or RangeTransferStep.Chunk or RangeTransferStep.Seal)
            return MatchesPreparation(decision, record, proposing);

        var decided = decision.Decision != 0 && record.Decision == new HandoffLogPosition(decision.Decision, decision.DecisionTerm);
        return (decided, decision.Aborted) switch
        {
            (false, _) => false,
            (_, true) => record.Step == RangeTransferStep.Abort ||
                         (record.Step == RangeTransferStep.ReleaseFence && (decision.Cleanup == null || record.Position == decision.Cleanup)),
            _ => MatchesCommitted(decision, record),
        };
    }

    internal static bool MatchesRetainedChild(CatalogCheckpoint? catalog, RangeTransferReplay replay, in RangeRoute parent, ulong hash, in ClusterDirectHint hint)
    {
        if (catalog == null || hint.Range is not { } stamp || hint.Asking || stamp.Attempt != Guid.Empty)
            return false;

        // The source still replays the parent until Retire. Only the frozen suffix changes owner.
        foreach (var record in replay.Participants)
        {
            var transfer = record.Identity;
            if (record.Step != RangeTransferStep.Freeze || transfer.Parent != parent || hash >= transfer.Start ||
                transfer.SourceConfiguration != stamp.Configuration)
                continue;

            var proof = Find(catalog, transfer);
            if (proof is not { Published: > 0, Aborted: false, Change.IsSplitTransfer: true } || !Matches(proof, record, false))
                continue;

            var left = proof.Change.Successors[0];
            return left.Owner == parent.Owner && left.Start <= hash && hash < left.End && left.Id == stamp.RangeId && left.Epoch == hint.Epoch;
        }

        return false;
    }

    private static bool MatchesCommitted(RangeDecision decision, RangeTransferRecord record)
    {
        return record.Freeze == decision.Barrier && record.Seal == decision.Ready && record.Step switch
        {
            RangeTransferStep.Activate => string.Equals(record.Digest, decision.Digest, StringComparison.Ordinal) &&
                                          (decision.Applied == null || record.Position == decision.Applied),
            _ => decision.Published != 0 && record.Publication == new HandoffLogPosition(decision.Published, decision.PublicationTerm) && PublishedStep(decision, record),
        };
    }

    private static bool MatchesPreparation(RangeDecision decision, RangeTransferRecord record, bool proposing)
    {
        return decision.Decision == 0 || (!proposing && (decision.Aborted || (record.Freeze == decision.Barrier && record.Step switch
        {
            RangeTransferStep.Seal => record.Position == decision.Ready && string.Equals(record.Digest, decision.Digest, StringComparison.Ordinal),
            RangeTransferStep.Chunk => decision.Ready!.Value.Follows(record.Position),
            _ => record.Position == decision.Barrier,
        })));
    }

    private static bool PublishedStep(RangeDecision decision, RangeTransferRecord record) => record.Step switch
    {
        RangeTransferStep.Publish => string.Equals(record.Digest, decision.Digest, StringComparison.Ordinal) && record.Position.Follows(decision.Applied!.Value),
        RangeTransferStep.Retire => decision.Cleanup == null || record.Position == decision.Cleanup,
        _ => false,
    };
}
