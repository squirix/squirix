using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Assigns separate log positions to eligible staging records and checks acknowledgement at the applied boundary.</summary>
internal sealed class HandoffStageRun
{
    private readonly List<(int Offset, ReplicaTargetStageRecord Seal)> _positions = [];
    private readonly Dictionary<int, ReplicaTargetStageRecord> _bySlot = [];
    private readonly int _requested;
    private readonly HandoffLogPosition _first;

    internal HandoffStageRun(int requested, HandoffLogPosition first)
    {
        _requested = requested;
        _first = first;
    }

    internal static ReplicaTargetStageState? MatchingStage(ReplicaTargetStageState? state, ReplicaTargetStageRecord command) =>
        state?.Intent == command.Intent && state.SourceFreeze == command.SourceFreeze && state.ChunkCount == command.Sequence &&
        string.Equals(state.Digest, command.Digest, StringComparison.Ordinal)
            ? ReplayedStage(state, command)
            : null;

    internal FollowerLogEntry? Prepare(int offset, ReplicaTargetStageRecord command, ReplicaTargetStageState? previous)
    {
        if (MatchingStage(previous, command) is { } retained)
        {
            _positions.Add((offset, command with { Position = retained.LastPosition }));
            return null;
        }

        if (_bySlot.TryGetValue(command.Intent.Slot, out var existing))
        {
            // Empty wire slices can refer to different frames even for the same seal or activation.
            var repeated = command with
            {
                Position = existing.Position,
                Payload = command.Payload.IsEmpty && existing.Payload.IsEmpty ? existing.Payload : command.Payload,
            };
            if (repeated == existing)
                _positions.Add((offset, existing));

            return null;
        }

        var stamped = command with { Position = new HandoffLogPosition(_first.Index + ulong.CreateChecked(_bySlot.Count), _first.Term) };
        if (!stamped.HasShape() || !CanApply(previous, stamped))
            return null;

        var entry = new FollowerLogEntry(stamped.Position.Index, stamped.Position.Term, ReplicaTargetStageCodec.Encode(stamped));
        _bySlot.Add(stamped.Intent.Slot, stamped);
        _positions.Add((offset, stamped));
        return entry;
    }

    internal async Task<ReplicaTargetStageState?[]> ReadResultsAsync(IFollowerLog log, ulong appliedIndex, CancellationToken token)
    {
        var results = new ReplicaTargetStageState?[_requested];
        var within = Math.Min((await log.GetStatusAsync(token).ConfigureAwait(false)).CommitIndex, appliedIndex);
        foreach (var (offset, seal) in _positions)
            results[offset] = await ReadExactAsync(log, seal, within, token).ConfigureAwait(false);

        return results;
    }

    private static ReplicaTargetStageState? ReplayedStage(ReplicaTargetStageState state, ReplicaTargetStageRecord command) =>
        command.Action switch
        {
            ReplicaTargetStageAction.Seal when state is { IsTerminal: false, Ready: not null } => state,
            ReplicaTargetStageAction.Activate when state.Ready == command.SealedAt && state.ActivationDecisionIndex == command.ActivationDecisionIndex => state,
            _ => null,
        };

    private static bool CanApply(ReplicaTargetStageState? previous, ReplicaTargetStageRecord command) =>
        command.Action switch
        {
            ReplicaTargetStageAction.Seal => ReplicaTargetStageHistory.AcceptsSeal(previous, command),
            ReplicaTargetStageAction.Activate => previous?.AcceptsActivation(command) == true,
            _ => false,
        };

    private static async ValueTask<ReplicaTargetStageState?> ReadExactAsync(
        IFollowerLog log, ReplicaTargetStageRecord seal, ulong within, CancellationToken token)
    {
        if (seal.Position.Index > within)
            return null;

        var state = await log.ReadTargetStageAsync(seal.Intent.Slot, within, token).ConfigureAwait(false);
        return state?.LastPosition == seal.Position ? MatchingStage(state, seal) : null;
    }
}
