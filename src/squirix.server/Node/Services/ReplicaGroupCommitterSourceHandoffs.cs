using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Commits source fences and terminal records for independent slots in one Raft append.</summary>
internal static class ReplicaGroupCommitterSourceHandoffs
{
    extension(ReplicaGroupCommitter committer)
    {
        internal Task<HandoffLogPosition?> CommitSourceRunItemAsync(ReplicaSourceHandoffRecord command, int bytes, CancellationToken token) =>
            committer.SourceHandoffs.SubmitAsync(
                command, bytes, committer.CommitSourceRunAsync, committer.CommitBudget, committer.BudgetTimeProvider, token);

        private async Task<HandoffLogPosition?[]> CommitSourceRunAsync(
            HandoffCommitQueue<ReplicaSourceHandoffRecord, HandoffLogPosition?>.Cohort batch, CancellationToken token)
        {
            if (committer.Applier.SourceAuthority is not { } authority || committer.Election == null)
                throw new InvalidOperationException("A source fence requires an elected dynamic data group.");

            await committer.WaitForLocalRecoveryAsync(token).ConfigureAwait(false);
            using var catchUp = await committer.CatchUpGate.LockAsync(token).ConfigureAwait(false);
            using var gate = await committer.Gate.LockAsync(token).ConfigureAwait(false);
            committer.SourceHandoffs.Detach(batch);
            var (coordinator, factory) = await committer.EnsureStartedAsync(true, token).ConfigureAwait(false);

            var positions = new HandoffLogPosition?[batch.Commands.Count];
            var run = committer.PrepareSourceRun(batch.Commands, authority, factory, positions);
            if (run.Length > 0)
            {
                _ = await committer.CommitWithPreAppendResyncAsync(coordinator, run[0], run.Length > 1 ? run : null).ConfigureAwait(false);
                committer.RunningPipeline?.Heartbeat(true);
            }

            VerifyApplied(positions, batch.Commands, authority, committer.Applier.AppliedIndex);
            return positions;
        }

        private PreparedReplicaMutation[] PrepareSourceRun(
            List<ReplicaSourceHandoffRecord> commands, ReplicaSourceAuthority authority, ReplicaMutationFactory factory, HandoffLogPosition?[] positions)
        {
            var run = new List<PreparedReplicaMutation>(commands.Count);
            var slots = new HashSet<int>();
            var first = committer.PeekNextIndex();
            var term = committer.Tenure!.Term;
            for (var i = 0; i < commands.Count; i++)
            {
                var command = commands[i];
                if (slots.Contains(command.Intent.Slot) || !ReplicaGroupCommitterCommits.AuthorizesHandoffSource(committer, command))
                    continue;

                var next = new HandoffLogPosition(first + ulong.CreateChecked(run.Count), term);
                var stamped = command with { Position = next };
                if (command.Action == ReplicaSourceHandoffAction.Freeze &&
                    authority.Read(command.Intent.Slot)?.Frozen is { } existing && existing.Intent == command.Intent)
                {
                    positions[i] = existing.Position;
                    continue;
                }

                if (!stamped.HasShape() || authority.Plan(stamped).IsEmpty)
                    continue;

                var entry = new FollowerLogEntry(next.Index, next.Term, ReplicaSourceHandoffCodec.Encode(stamped));
                run.Add(factory.Rebuild(entry));
                positions[i] = next;
                _ = slots.Add(command.Intent.Slot);
            }

            return [.. run];
        }
    }

    private static void VerifyApplied(
        HandoffLogPosition?[] positions, List<ReplicaSourceHandoffRecord> commands, ReplicaSourceAuthority authority, ulong applied)
    {
        for (var i = 0; i < positions.Length; i++)
        {
            if (positions[i] is { } position &&
                (position.Index > applied || authority.Read(commands[i].Intent.Slot)?.LastPosition != position))
                positions[i] = null;
        }
    }
}
