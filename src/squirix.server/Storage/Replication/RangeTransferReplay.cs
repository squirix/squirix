using System;
using System.Collections.Generic;
using System.IO;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Storage.Replication;

/// <summary>Validates an ordered committed prefix before exposing any recovered stage.</summary>
internal sealed partial class RangeTransferReplay
{
    private readonly Dictionary<Guid, RangeTransferRecord> _latest = [];
    private readonly Dictionary<Guid, ulong> _pins = [];
    private Dictionary<Guid, RangeReceiptBudget>? _incoming;
    private readonly Guid _cluster;
    private readonly Guid _group;
    private readonly ulong _configuration;

    internal RangeTransferReplay(Guid cluster, Guid group, ulong configuration)
    {
        if (cluster == Guid.Empty || group == Guid.Empty || configuration == 0)
            throw new InvalidDataException("Missing range replay identity.");

        _cluster = cluster;
        _group = group;
        _configuration = configuration;
    }

    internal Dictionary<Guid, RangeTransferRecord>.ValueCollection Participants => _latest.Values;

    internal RangeReceiptBudget Incoming
    {
        get
        {
            var total = default(RangeReceiptBudget);
            if (_incoming != null)
            {
                foreach (var reservation in _incoming.Values)
                    total = total.Add(reservation);
            }

            return total;
        }
    }

    internal void ReserveReceipts(Guid attempt, RangeReceiptBudget reservation) =>
        (_incoming ??= []).Add(attempt, reservation);

    internal bool TryGetReceiptPin(Guid attempt, out ulong first, out RangeReceiptBudget reservation)
    {
        reservation = default;
        return _pins.TryGetValue(attempt, out first) && _incoming != null && _incoming.TryGetValue(attempt, out reservation);
    }

    internal HandoffLogPosition Last { get; private set; }

    internal bool Matches(RangeGroupImage image) =>
        _cluster == image.Cluster && _group == image.Group && _configuration == image.Configuration && Last == image.Applied;

    internal bool Pins(ulong index)
    {
        foreach (ulong first in _pins.Values)
        {
            if (first <= index)
                return true;
        }

        return false;
    }

    // A geometry barrier is fully described by the checkpoint. A staged handoff also
    // needs chunks from the WAL and must never be treated as a transferable snapshot.
    internal bool BlocksTransfer(ulong index)
    {
        foreach (var pin in _pins)
        {
            if (pin.Value <= index && Geometry(pin.Key) is not { Step: RangeGeometryStep.Fence or RangeGeometryStep.Apply })
                return true;
        }

        return false;
    }

    internal bool IsClosed(RangeTransferIdentity transfer)
    {
        foreach (var item in _latest.Values)
        {
            if (item.Step == RangeTransferStep.Publish && item.Identity.Parent == transfer.Parent &&
                item.Identity.Plan == transfer.Plan && item.Identity.Through == null)
                return true;
        }

        return false;
    }

    internal RangeTransferReplay Fork() => Copy(_configuration);

    internal RangeTransferReplay Reconfigure(ulong configuration)
    {
        if (configuration <= _configuration || _pins.Count != 0)
            throw new InvalidDataException("A configuration cannot supersede active range transfers.");
        return Copy(configuration);
    }

    private RangeTransferReplay Copy(ulong configuration)
    {
        var copy = new RangeTransferReplay(_cluster, _group, configuration) { Last = Last };
        if (_incoming is { Count: > 0 })
            copy._incoming = new(_incoming);
        foreach (var item in _latest)
            copy._latest.Add(item.Key, item.Value);
        foreach (var pin in _pins)
            copy._pins.Add(pin.Key, pin.Value);
        foreach (var item in _geometry)
            copy._geometry.Add(item.Key, item.Value);
        return copy;
    }

    internal RangeTransferRecord? Latest(Guid attempt) => _latest.GetValueOrDefault(attempt);

    internal void CompletePrefix(HandoffLogPosition applied)
    {
        if (!applied.IsValid() || (applied != Last && !applied.Follows(Last)))
            throw new InvalidDataException("Applied prefix contradicts transfer history.");

        Last = applied;
    }

    internal void Append(ReadOnlySpan<byte> bytes, HandoffLogPosition expected)
    {
        var record = RangeTransferRecord.Decode(bytes);
        AppendCore(record, expected, false);
    }

    // A snapshot can summarize the aggregate only after all of its effects have become durable.
    // The image reader must also verify the matching terminal record before returning this replay.
    internal void AppendSnapshot(RangeTransferRecord record, bool summarized) =>
        AppendCore(record, record.Position, summarized);

    private void AppendCore(RangeTransferRecord record, HandoffLogPosition expected, bool summarized)
    {
        var intent = record.Identity;
        var source = intent.Parent.Owner == _group;
        var previous = Latest(intent.Attempt);
        if (previous == null)
        {
            if (_geometry.ContainsKey(intent.Attempt) || GeometryBlocks(intent.Start, intent.End))
                throw new InvalidDataException("A transfer conflicts with an applied geometry record.");
            foreach (var active in _pins.Keys)
            {
                if (_latest.TryGetValue(active, out var transfer) && intent.Overlaps(transfer.Identity))
                    throw new InvalidDataException("Overlapping unreleased transfer attempts.");
            }
        }

        if (record.Position != expected || !expected.Follows(Last) || intent.Cluster != _cluster || record.Group != _group ||
            (source ? intent.SourceConfiguration : intent.TargetConfiguration) > _configuration ||
            previous != null && (previous.Identity != intent || previous.Freeze != record.Freeze))
            throw new InvalidDataException("Range record does not match the durable participant prefix.");

        var count = previous?.Sequence ?? 0;
        var digest = previous?.Digest ?? ReplicaTargetStageDigest.Empty;
        if (summarized)
        {
            if (previous != null || source || record.Step is not (RangeTransferStep.Seal or RangeTransferStep.Abort) ||
                record.Sequence <= 0 || (ulong)record.Sequence >= record.Position.Index ||
                record.Digest == ReplicaTargetStageDigest.Empty)
                throw new InvalidDataException("Invalid range snapshot chunk summary.");

            count = record.Sequence;
            digest = record.Digest;
        }
        bool staging = previous == null || previous.Step == RangeTransferStep.Chunk;
        bool matches = record.Sequence == count && record.Digest == digest;
        bool valid = record.Step switch
        {
            RangeTransferStep.Freeze => previous == null,
            RangeTransferStep.Chunk => staging && record.Sequence == count,
            RangeTransferStep.Seal => staging && matches,
            RangeTransferStep.Activate => previous?.Step == RangeTransferStep.Seal && matches && previous.Seal == record.Seal,
            RangeTransferStep.Publish => previous?.Step == RangeTransferStep.Activate && matches &&
                previous.Seal == record.Seal && previous.Decision == record.Decision,
            RangeTransferStep.Abort => (staging || previous?.Step == RangeTransferStep.Seal) && matches && record.Seal == previous?.Seal,
            RangeTransferStep.ReleaseFence when record.Freeze == default => previous == null && matches,
            RangeTransferStep.ReleaseFence or RangeTransferStep.Retire => previous?.Step == RangeTransferStep.Freeze && matches,
            _ => false,
        };
        if (!valid)
            throw new InvalidDataException("Incomplete, reordered or conflicting range history.");

        if (record.Step == RangeTransferStep.Chunk)
            record = record with { Sequence = checked(count + 1), Digest = ReplicaTargetStageDigest.Extend(digest, record.Digest), Chunk = default };

        if (record.Step is RangeTransferStep.Activate or RangeTransferStep.Abort)
            _ = _incoming?.Remove(intent.Attempt);

        if (record.Step is RangeTransferStep.Publish or RangeTransferStep.Abort or RangeTransferStep.Retire or RangeTransferStep.ReleaseFence)
            _ = _pins.Remove(intent.Attempt);
        else
            _ = _pins.TryAdd(intent.Attempt, expected.Index);

        _latest[intent.Attempt] = record;
        Last = expected;
    }
}
