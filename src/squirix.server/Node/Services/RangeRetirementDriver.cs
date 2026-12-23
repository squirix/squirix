using System;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Attest a drained group at a quorum-confirmed applied boundary, then retire by catalog CAS.</summary>
internal static class RangeRetirementDriver
{
    internal static async Task<RangeGroupLifecycleProof> ProveAsync(
        ReplicaGroupCommitter leader, Guid cluster, Guid group, ulong revision, CancellationToken token)
    {
        var pipeline = leader.RunningPipeline;
        await leader.ConfirmReadAsync(token).ConfigureAwait(false);
        using var catchUp = await leader.CatchUpGate.LockAsync(token).ConfigureAwait(false);
        using var guard = await leader.Gate.LockAsync(token).ConfigureAwait(false);
        if (leader.Applier.ReplicaGroup != group || leader.Registry.EntryPolicy.RangeCluster != cluster ||
            !leader.Registry.TryGetLog(leader.GroupId, out var log))
            throw ServerOpContract.SlotTransferInProgress();

        var status = await log.GetStatusAsync(token).ConfigureAwait(false);
        if (pipeline?.VotingConfiguration is not { IsJoint: false } voting ||
            !ReferenceEquals(pipeline, leader.RunningPipeline) || leader.IsRetiring ||
            leader.Election?.ReadRoute() is not { HasAuthority: true } view || view.Term != pipeline.Term ||
            status.LastLogIndex != status.CommitIndex || status.CommitIndex != leader.Applier.AppliedIndex ||
            pipeline.NextLogIndex != status.CommitIndex + 1 ||
            leader.Applier.RangePrefix is not { } prefix ||
            !prefix.Matches(cluster, group, voting.Index, new HandoffLogPosition(status.CommitIndex, view.Term)) ||
            !IsEmpty(prefix) || leader.ReadCatalog?.Invoke() is not { Ranges: not null } current ||
            current.ClusterId != cluster || current.Revision != revision ||
            !RangeGroupLifecycle.IsDraining(current, group) || RangeGroupLifecycle.IsRetired(current, group) ||
            RangeGroupLifecycle.Referenced(current, group))
            throw ServerOpContract.SlotTransferInProgress();

        var proof = new RangeGroupLifecycleProof(cluster, group, revision, voting.Index, status.CommitIndex, view.Term, 0, 0);
        if (Accepts(current, in proof))
            return proof;

        // Cleanup may be the last entry of an idle group. Commit one later boundary.
        // On retry reuse the applied boundary even if the previous reply was lost.
        proof = proof with { BarrierIndex = checked(status.CommitIndex + 1) };
        if (!Accepts(current, in proof))
            throw ServerOpContract.SlotTransferInProgress();

        var (coordinator, factory) = await leader.EnsureStartedAsync(true, token).ConfigureAwait(false);
        if (!ReferenceEquals(pipeline, leader.RunningPipeline) || pipeline.NextLogIndex != proof.BarrierIndex)
            throw ServerOpContract.SlotTransferInProgress();
        _ = await leader.CommitWithPreAppendResyncAsync(coordinator, factory.PrepareLeaderTerm(proof.BarrierIndex)).ConfigureAwait(false);
        var unavailable = leader.Applier.RangePrefix is not { } applied ||
            !applied.Matches(cluster, group, voting.Index, new HandoffLogPosition(proof.BarrierIndex, view.Term)) ||
            !IsEmpty(applied) || leader.ReadCatalog?.Invoke()?.Revision != revision ||
            leader.Election.ReadRoute() is not { HasAuthority: true } after || after.Term != view.Term;
        return unavailable ? throw ServerOpContract.SlotTransferInProgress() : proof;
    }

    internal static bool IsEmpty(RangeServingPrefix prefix)
    {
        var image = prefix.Image;
        if (image.Owned.Length != 0 || image.Receipts.Length != 0 || image.Imports.Length != 0 ||
            !prefix.CanReconfigure(image.Applied.Index, image.Configuration))
            return false;

        foreach (var grant in image.Grants)
        {
            if (grant.Effective != 0 || grant.Charged != 0)
                return false;
            foreach (var attempt in grant.History)
            {
                if (!attempt.Settled)
                    return false;
            }
        }

        return true;
    }

    internal static async Task<bool> AdvanceAsync(
        CatalogCheckpoint state, Guid group, RangeHandoffDriver.Peers peers, CancellationToken token)
    {
        var proof = await peers.RetirementAsync!(group, state.Revision, token).ConfigureAwait(false);
        if (proof.Cluster != state.ClusterId || proof.Group != group || proof.Revision != state.Revision)
            return false;

        // A lagging owner must not put an invalid retirement in the replicated catalog.
        if (!Accepts(state, in proof))
            return false;

        var command = new RangeCatalogCommand(RangeCatalogAction.Retire, state.Revision, Retirement: proof);
        var next = await peers.DecideAsync(
            new CatalogLogCommand(
                CatalogLogCommand.RangeVersion,
                state.ClusterId,
                0,
                0,
                CatalogOperation.Range,
                null,
                null,
                null,
                Range: command),
            token).ConfigureAwait(false);
        return RangeGroupLifecycle.IsRetired(next, group);
    }

    private static bool Accepts(CatalogCheckpoint state, in RangeGroupLifecycleProof proof)
    {
        try
        {
            _ = RangeGroupLifecycle.Retire(state, in proof, checked(state.Revision + 1));
            return true;
        }
        catch (InvalidDataException)
        {
            return false;
        }
    }
}
