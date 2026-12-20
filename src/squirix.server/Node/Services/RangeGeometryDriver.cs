using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Each turn re-reads both durable prefixes. Lost replies never create a second barrier.</summary>
internal static class RangeGeometryDriver
{
    internal sealed class IndivisibleException : Exception { }

    internal static bool NeedsSplitCheck(CatalogCheckpoint? state, RangeDecision proof) =>
        proof.Decision == 0 && proof.Change.Successors.Length == 2 &&
        state?.Ranges?.Metadata.Placement.Pending is { Kind: RangePlacementKind.SplitAndMove } intent &&
        intent.Id == proof.Change.Plan;

    internal static async Task<RangeGeometryRecord> AdvanceOwnerAsync(
        ReplicaGroupCommitter leader, Guid cluster, RangeDecision proof, CancellationToken token)
    {
        var pipeline = leader.RunningPipeline;
        await leader.ConfirmReadAsync(token).ConfigureAwait(false);
        var change = proof.Change;
        var owner = change.Parents[0].Owner;
        if (change.IsTransfer || proof.Released != 0 || leader.Applier.ReplicaGroup != owner ||
            pipeline?.VotingConfiguration is not { IsJoint: false } voting || voting.Index != change.SourceConfiguration ||
            leader.Applier.RangePrefix is not { } prefix ||
            !prefix.Matches(cluster, owner, voting.Index, new HandoffLogPosition(leader.Applier.AppliedIndex, pipeline.Term)) ||
            !ReferenceEquals(pipeline, leader.RunningPipeline))
            throw ServerOpContract.SlotTransferInProgress();

        var previous = prefix.ForkReplay().Geometry(change.Attempt);
        if (previous != null && !RangeParticipant.MatchesGeometry(proof, previous))
            throw ServerOpContract.SlotTransferInProgress();
        var step = Expected(proof);
        if (previous?.Step == step)
            return previous;

        var command = new RangeGeometryRecord(cluster, change, proof.Reservation, step, default,
            previous?.Barrier ?? default, new(proof.Decision, proof.DecisionTerm), new(proof.Published, proof.PublicationTerm));
        return await leader.CommitGeometryAsync(command, pipeline.Term, token).ConfigureAwait(false);
    }

    internal static RangeGeometryStep Expected(RangeDecision proof) =>
        proof.Aborted ? RangeGeometryStep.Abort :
        proof.Decision == 0 ? RangeGeometryStep.Fence :
        proof.Published == 0 ? RangeGeometryStep.Apply : RangeGeometryStep.Release;

    internal static async Task<bool> AdvanceAsync(
        CatalogCheckpoint catalog, RangeDecision proof, RangeHandoffDriver.Peers peers, CancellationToken token)
    {
        if (peers.GeometryAsync == null || proof.Released != 0 || proof.Change.IsTransfer)
            return false;

        RangeGeometryRecord record;
        try
        {
            record = await peers.GeometryAsync(proof, token).ConfigureAwait(false);
        }
        catch (IndivisibleException) when (NeedsSplitCheck(catalog, proof))
        {
            var abort = new RangeCatalogCommand(RangeCatalogAction.Abort, catalog.Revision, proof.Change);
            var state = await peers.DecideAsync(new CatalogLogCommand(CatalogLogCommand.RangeVersion, catalog.ClusterId,
                0, 0, CatalogOperation.Range, null, null, null, Range: abort), token).ConfigureAwait(false);
            if (state.Ranges != null)
            {
                foreach (var item in state.Ranges.Metadata.Decisions)
                {
                    if (item.Reservation == proof.Reservation && item.Change.SameAs(proof.Change))
                        return item.Aborted;
                }
            }

            return false;
        }
        if (record.Cluster != catalog.ClusterId || record.Step != Expected(proof) ||
            !RangeParticipant.MatchesGeometry(proof, record))
            return false;

        var command = record.Step switch
        {
            RangeGeometryStep.Fence => new RangeCatalogCommand(RangeCatalogAction.Commit, catalog.Revision, proof.Change,
                Barrier: record.Position, Digest: record.FenceDigest()),
            RangeGeometryStep.Apply => new RangeCatalogCommand(RangeCatalogAction.Publish, catalog.Revision, proof.Change,
                Decision: proof.Decision, Applied: record.Position),
            _ => new RangeCatalogCommand(RangeCatalogAction.Release, catalog.Revision, proof.Change,
                Decision: proof.Decision, Cleanup: record.Position),
        };
        var updated = await peers.DecideAsync(new CatalogLogCommand(CatalogLogCommand.RangeVersion, catalog.ClusterId,
            0, 0, CatalogOperation.Range, null, null, null, Range: command), token).ConfigureAwait(false);
        return RangeParticipant.GeometryProof(updated, record) is { } actual &&
            RangeParticipant.MatchesGeometry(actual, record) && record.Step switch
            {
                RangeGeometryStep.Fence => !actual.Aborted && actual.Barrier == record.Position,
                RangeGeometryStep.Apply => actual.Applied == record.Position,
                _ => actual.Cleanup == record.Position,
            };
    }
}
