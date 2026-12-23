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
    private readonly Guid _cluster;
    private readonly Guid _group;
    private readonly ulong _configuration;
    private Dictionary<Guid, RangeReceiptBudget>? _incoming;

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

    internal HandoffLogPosition Last { get; private set; }

    internal void ReserveReceipts(Guid attempt, RangeReceiptBudget reservation) =>
        (_incoming ??= []).Add(attempt, reservation);

    internal bool TryGetReceiptPin(Guid attempt, out ulong first, out RangeReceiptBudget reservation)
    {
        reservation = default;
        return _pins.TryGetValue(attempt, out first) && _incoming != null && _incoming.TryGetValue(attempt, out reservation);
    }

    internal bool Matches(RangeGroupImage image) =>
        _cluster == image.Cluster && _group == image.Group && _configuration == image.Configuration && Last == image.Applied;

    internal bool Pins(ulong index)
    {
        foreach (var first in _pins.Values)
        {
            if (first <= index)
                return true;
        }

        return false;
    }

    /// <summary>
    /// A geometry barrier is fully described by the checkpoint. A staged handoff also
    /// needs chunks from the WAL and must never be treated as a transferable snapshot.
    /// </summary>
    /// <param name="index">The log or inventory position to inspect.</param>
    /// <returns>Whether transfer must wait for the specified position.</returns>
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

    internal RangeTransferReplay Reconfigure(ulong configuration) =>
        configuration <= _configuration || _pins.Count != 0
            ? throw new InvalidDataException("A configuration cannot supersede active range transfers.")
            : Copy(configuration);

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

    /// <summary>
    /// A snapshot can summarize the aggregate only after all of its effects have become durable.
    /// The image reader must also verify the matching terminal record before returning this replay.
    /// </summary>
    /// <param name="record">The participant record.</param>
    /// <param name="summarized">Whether the state has been summarized.</param>
    internal void AppendSnapshot(RangeTransferRecord record, bool summarized) =>
        AppendCore(record, record.Position, summarized);

    private RangeTransferReplay Copy(ulong configuration)
    {
        var copy = new RangeTransferReplay(_cluster, _group, configuration) { Last = Last };
        if (_incoming is { Count: > 0 })
        {
            copy._incoming = [];
            _ = copy._incoming.EnsureCapacity(_incoming.Count);
            foreach (var incoming in _incoming)
                copy._incoming.Add(incoming.Key, incoming.Value);
        }

        foreach (var item in _latest)
            copy._latest.Add(item.Key, item.Value);
        foreach (var pin in _pins)
            copy._pins.Add(pin.Key, pin.Value);
        foreach (var item in _geometry)
            copy._geometry.Add(item.Key, item.Value);
        return copy;
    }

    private void CheckNewTransfer(RangeTransferIdentity intent)
    {
        if (_geometry.ContainsKey(intent.Attempt) || GeometryBlocks(intent.Start, intent.End))
            throw new InvalidDataException("A transfer conflicts with an applied geometry record.");
        foreach (var active in _pins.Keys)
        {
            if (_latest.TryGetValue(active, out var transfer) && intent.Overlaps(transfer.Identity))
                throw new InvalidDataException("Overlapping unreleased transfer attempts.");
        }
    }

    private void AppendCore(RangeTransferRecord record, HandoffLogPosition expected, bool summarized)
    {
        var intent = record.Identity;
        var source = intent.Parent.Owner == _group;
        var previous = Latest(intent.Attempt);
        if (previous == null)
            CheckNewTransfer(intent);

        if (record.Position != expected || !expected.Follows(Last) || intent.Cluster != _cluster || record.Group != _group ||
            (source ? intent.SourceConfiguration : intent.TargetConfiguration) > _configuration ||
            (previous != null && (previous.Identity != intent || previous.Freeze != record.Freeze)))
            throw new InvalidDataException("Range record does not match the durable participant prefix.");

        record = TransferTransition.Validate(record, previous, source, summarized);

        if (record.Step is RangeTransferStep.Activate or RangeTransferStep.Abort)
            _ = _incoming?.Remove(intent.Attempt);

        if (record.Step is RangeTransferStep.Publish or RangeTransferStep.Abort or RangeTransferStep.Retire or RangeTransferStep.ReleaseFence)
            _ = _pins.Remove(intent.Attempt);
        else
            _ = _pins.TryAdd(intent.Attempt, expected.Index);

        _latest[intent.Attempt] = record;
        Last = expected;
    }

    private static class TransferTransition
    {
        internal static RangeTransferRecord Validate(RangeTransferRecord record, RangeTransferRecord? previous, bool source, bool summarized)
        {
            var count = previous?.Sequence ?? 0;
            var digest = previous?.Digest ?? ReplicaTargetStageDigest.Empty;
            if (summarized)
            {
                var emptyDigest = ReplicaTargetStageDigest.Empty;
                if (previous != null || source || record.Step is not (RangeTransferStep.Seal or RangeTransferStep.Abort) ||
                    record.Sequence <= 0 || Convert.ToUInt64(record.Sequence) >= record.Position.Index ||
                    string.Equals(record.Digest, emptyDigest, StringComparison.Ordinal))
                    throw new InvalidDataException("Invalid range snapshot chunk summary.");

                count = record.Sequence;
                digest = record.Digest;
            }

            return record.Step switch
            {
                _ when !IsAllowed(record, previous, count, digest) => throw new InvalidDataException("Incomplete, reordered or conflicting range history."),
                RangeTransferStep.Chunk => record with { Sequence = checked(count + 1), Digest = ReplicaTargetStageDigest.Extend(digest, record.Digest), Chunk = default },
                _ => record,
            };
        }

        private static bool IsAllowed(RangeTransferRecord record, RangeTransferRecord? previous, int count, string digest)
        {
            var staging = previous == null || previous.Step == RangeTransferStep.Chunk;
            var matches = record.Sequence == count && string.Equals(record.Digest, digest, StringComparison.Ordinal);
            return record.Step switch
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
        }
    }
}
