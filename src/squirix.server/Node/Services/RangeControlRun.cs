using System;
using System.IO;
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

    internal FollowerLogEntry? Prepare(int offset, in Request request, Func<RangeTransferRecord, bool> authorized)
    {
        var command = request.Record;
        if (command.Step is not (RangeTransferStep.Seal or RangeTransferStep.Activate) ||
            command.Sequence != 0 || !command.Chunk.IsEmpty || command.Position != default ||
            !StringComparer.Ordinal.Equals(command.Digest, ReplicaTargetStageDigest.Empty) || (command.Step == RangeTransferStep.Seal && command.Seal != null) ||
            (request.ExpectedTerm != null && request.ExpectedTerm != _first.Term))
            return null;

        var prior = _pending.Latest(command.Identity.Attempt);
        if (prior?.Step == command.Step)
        {
            var repeated = command with
            {
                Position = prior.Position,
                Chunk = prior.Chunk,
                Seal = SealPosition(command, prior.Position),
            };
            if (repeated == prior && authorized(prior))
                _proposals[offset] = prior;
            return null;
        }

        // A seal in this same run cannot establish a catalog decision for an activation.
        if (prior != null && prior.Position.Index >= _first.Index)
            return null;

        var stamp = new HandoffLogPosition(checked(_first.Index + ulong.CreateChecked(_count)), _first.Term);
        var record = command with { Position = stamp, Seal = SealPosition(command, stamp), Chunk = default };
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
        for (var i = 0; i < results.Length; i++)
        {
            if (_proposals[i] is { } expected && expected.Position.Index <= applied &&
                recovered.Latest(expected.Identity.Attempt) is { } actual && actual.Chunk.IsEmpty &&
                expected with { Chunk = actual.Chunk } == actual)
                results[i] = actual;
        }

        return results;
    }

    private static HandoffLogPosition? SealPosition(RangeTransferRecord command, HandoffLogPosition position) =>
        command.Step == RangeTransferStep.Seal ? position : command.Seal;

    internal readonly record struct Request(RangeTransferRecord Record, ulong? ExpectedTerm);
}
