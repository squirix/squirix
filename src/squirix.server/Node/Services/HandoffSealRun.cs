using System;
using System.Collections.Generic;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Runtime.Contracts;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Services;

/// <summary>Assigns separate log positions to eligible seals and reconstructs acknowledgements at the applied boundary.</summary>
internal sealed class HandoffSealRun
{
    private readonly List<(int Offset, ReplicaTargetStageRecord Seal)> _positions = [];
    private readonly Dictionary<int, ReplicaTargetStageRecord> _bySlot = [];
    private readonly int _requested;
    private readonly HandoffLogPosition _first;

    internal HandoffSealRun(int requested, HandoffLogPosition first)
    {
        _requested = requested;
        _first = first;
    }

    internal static ReplicaTargetStageState? MatchingSeal(ReplicaTargetStageState? state, ReplicaTargetStageRecord seal) =>
        state is { IsTerminal: false, Ready: not null, ChunkCount: 0 } &&
        state.Intent == seal.Intent && state.SourceFreeze == seal.SourceFreeze && EmptyHandoffCertificate.HasEmptyDigest(state.Digest)
            ? state
            : null;

    internal FollowerLogEntry? Prepare(int offset, ReplicaTargetStageRecord command, ReplicaTargetStageState? previous)
    {
        if (MatchingSeal(previous, command)?.Ready is { } retained)
        {
            _positions.Add((offset, command with { Position = retained }));
            return null;
        }

        if (_bySlot.TryGetValue(command.Intent.Slot, out var existing))
        {
            var repeated = command with { Position = existing.Position };
            if (repeated == existing)
                _positions.Add((offset, existing));

            return null;
        }

        var stamped = command with { Position = new HandoffLogPosition(_first.Index + ulong.CreateChecked(_bySlot.Count), _first.Term) };
        if (!stamped.HasShape() || !ReplicaTargetStageHistory.AcceptsSeal(previous, stamped))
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

    private static async ValueTask<ReplicaTargetStageState?> ReadExactAsync(
        IFollowerLog log, ReplicaTargetStageRecord seal, ulong within, CancellationToken token)
    {
        if (seal.Position.Index > within)
            return null;

        var state = await log.ReadTargetStageAsync(seal.Intent.Slot, within, token).ConfigureAwait(false);
        return state?.Ready == seal.Position ? MatchingSeal(state, seal) : null;
    }
}
