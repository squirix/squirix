using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Combines independent empty seals and activations without sharing their Raft receipts.</summary>
internal sealed class RangeControlRun
{
    private readonly RangeTransferRecord?[] _proposals;
    private readonly RangeTransferReplay _pending;
    private readonly HandoffLogPosition _first;
    private int _count;

    internal RangeControlRun(int requested, RangeTransferReplay pending, HandoffLogPosition first)
    {
        _proposals = new RangeTransferRecord?[requested];
        _pending = pending;
        _first = first;
    }

    internal readonly record struct Request(RangeTransferRecord Record, ulong? ExpectedTerm);

    internal FollowerLogEntry? Prepare(int offset, Request request, Func<RangeTransferRecord, bool> authorized)
    {
        var command = request.Record;
        if (command.Step is not (RangeTransferStep.Seal or RangeTransferStep.Activate) ||
            command.Sequence != 0 || !command.Chunk.IsEmpty || command.Position != default ||
            command.Digest != ReplicaTargetStageDigest.Empty || (command.Step == RangeTransferStep.Seal && command.Seal != null) ||
            (request.ExpectedTerm.HasValue && request.ExpectedTerm != _first.Term))
            return null;

        var prior = _pending.Latest(command.Identity.Attempt);
        if (prior?.Step == command.Step)
        {
            var repeated = command with { Position = prior.Position, Chunk = prior.Chunk,
                Seal = command.Step == RangeTransferStep.Seal ? prior.Position : command.Seal };
            if (repeated == prior && authorized(prior))
                _proposals[offset] = prior;
            return null;
        }

        // A seal in this same run cannot establish a catalog decision for an activation.
        if (prior != null && prior.Position.Index >= _first.Index)
            return null;

        var stamp = new HandoffLogPosition(checked(_first.Index + (ulong)_count), _first.Term);
        var record = command with { Position = stamp, Seal = command.Step == RangeTransferStep.Seal ? stamp : command.Seal, Chunk = default };
        if (!authorized(record))
            return null;

        byte[] bytes;
        try
        {
            bytes = record.Encode();
            _pending.Append(bytes, stamp);
        }
        catch (InvalidDataException)
        {
            // Reject just this proposal. Applied history is never decoded through this path.
            return null;
        }

        _count++;
        _proposals[offset] = record;
        return new FollowerLogEntry(stamp.Index, stamp.Term, bytes);
    }

    internal RangeTransferRecord?[] Results(RangeTransferReplay recovered, ulong applied)
    {
        var results = new RangeTransferRecord?[_proposals.Length];
        for (int i = 0; i < results.Length; i++)
        {
            if (_proposals[i] is { } expected && expected.Position.Index <= applied &&
                recovered.Latest(expected.Identity.Attempt) is { } actual && actual.Chunk.IsEmpty &&
                (expected with { Chunk = actual.Chunk }) == actual)
                results[i] = actual;
        }

        return results;
    }
}

internal static class ReplicaRangeControlCommits
{
    extension(ReplicaGroupCommitter committer)
    {
        internal async Task<RangeTransferRecord> CommitControlAsync(RangeTransferRecord command, ulong? term, CancellationToken token)
        {
            var charge = HandoffCommitBounds.Charge(command.Identity.After, command.Identity.Through);
            return await committer.RangeControls.SubmitAsync(new(command, term), charge, committer.CommitControlsAsync,
                committer.CommitBudget, committer.BudgetTimeProvider, token).ConfigureAwait(false)
                ?? throw ServerOpContract.SlotTransferInProgress();
        }

        private async Task<RangeTransferRecord?[]> CommitControlsAsync(
            HandoffCommitQueue<RangeControlRun.Request, RangeTransferRecord?>.Cohort batch, CancellationToken token)
        {
            await committer.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var guard = await committer.Gate.LockAsync(token).ConfigureAwait(false);
            committer.RangeControls.Detach(batch);
            var (coordinator, factory) = await committer.EnsureStartedAsync(true, token).ConfigureAwait(false);
            var first = new HandoffLogPosition(committer.PeekNextIndex(), committer.Tenure!.Term);
            var group = committer.Applier.ReplicaGroup;
            if (committer.Registry.EntryPolicy.RangeCluster is not { } cluster ||
                committer.Applier.RangeParticipant is not { } participant ||
                committer.RunningPipeline?.VotingConfiguration is not { IsJoint: false } voting ||
                committer.Applier.RangePrefix is not { } prefix || first.Index != committer.Applier.AppliedIndex + 1 ||
                !prefix.Matches(cluster, group, voting.Index, new(first.Index - 1, first.Term)) ||
                committer.Election?.ReadRoute() is not { HasAuthority: true } route || route.Term != first.Term)
                throw ServerOpContract.SlotTransferInProgress();

            var run = new RangeControlRun(batch.Commands.Count, prefix.ForkReplay(), first);
            var entries = new List<PreparedReplicaMutation>(batch.Commands.Count);
            for (int i = 0; i < batch.Commands.Count; i++)
            {
                var request = batch.Commands[i];
                if (request.Record.Group == group && request.Record.Identity.Cluster == cluster &&
                    request.Record.Identity.TargetConfiguration == voting.Index &&
                    run.Prepare(i, request, participant.Authorizes) is { } entry)
                    entries.Add(factory.Rebuild(entry));
            }

            if (entries.Count > 0)
            {
                _ = await committer.CommitWithPreAppendResyncAsync(coordinator, entries[0], entries.Count > 1 ? [.. entries] : null).ConfigureAwait(false);
                committer.RunningPipeline?.Heartbeat(true);
            }

            var through = committer.Applier.AppliedIndex;
            if (committer.Applier.RangePrefix is not { } applied || !applied.Matches(cluster, group, voting.Index, new(through, first.Term)) ||
                committer.Election.ReadRoute() is not { HasAuthority: true } current || current.Term != first.Term)
                throw ServerOpContract.CommitOutcomeUnknown();

            return run.Results(applied.ForkReplay(), through);
        }
    }
}
