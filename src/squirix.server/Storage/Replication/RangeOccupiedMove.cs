using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>One occupied grant movement at the same WAL position as the corresponding data effect.</summary>
internal readonly record struct RangeOccupiedMove(Guid Attempt, HandoffLogPosition Position, RangeTransferStep Step, int Units)
{
    internal static long Validate(RangeGrantState grant, HandoffLogPosition applied)
    {
        long delta = 0;
        var attempts = new Dictionary<Guid, RangeOccupiedMove>();
        HandoffLogPosition? last = null;
        foreach (var move in grant.Occupied)
        {
            if (move.Attempt == Guid.Empty || !move.Position.IsValid() ||
                (move.Position != applied && !applied.Follows(move.Position)) ||
                (last.HasValue && !move.Position.Follows(last.Value)) || move.Units <= 0 || move.Units > grant.Capacity)
                throw Invalid();

            if (move.Step == RangeTransferStep.ReleaseFence)
            {
                if (!attempts.TryGetValue(move.Attempt, out var debit) ||
                    debit.Step != RangeTransferStep.Freeze || debit.Units != move.Units)
                    throw Invalid();
                attempts[move.Attempt] = move;
            }
            else if (move.Step is not (RangeTransferStep.Freeze or RangeTransferStep.Activate) ||
                !attempts.TryAdd(move.Attempt, move))
            {
                throw Invalid();
            }

            delta += move.Step == RangeTransferStep.Freeze ? -move.Units : move.Units;
            last = move.Position;
        }

        return delta;
    }

    internal static void VerifyHistory(RangeGrantState grant, RangeTransferReplay replay,
        Dictionary<ulong, RangeTransferRecord> evidence)
    {
        var frozen = 0;
        foreach (var move in grant.Occupied)
        {
            if (!evidence.TryGetValue(move.Position.Index, out var record) || record.Identity.Attempt != move.Attempt ||
                record.Position != move.Position || record.Step != move.Step ||
                (record.Step == RangeTransferStep.Activate && record.Sequence == 0))
                throw Invalid();

            if (move.Step == RangeTransferStep.Freeze && replay.Latest(move.Attempt)?.Step == RangeTransferStep.Freeze)
                frozen = checked(frozen + move.Units);
        }

        if (grant.Keys.Count != checked(grant.Charged + frozen))
            throw Invalid();
    }

    private static InvalidDataException Invalid() => new("Occupied capacity does not match the durable handoff.");
}
