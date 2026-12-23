using System;
using System.Buffers;
using System.Collections.Generic;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Storage.Replication;

/// <summary>Range metadata at an exact applied position, protected by the owning snapshot checksum.</summary>
/// <param name="Cluster">The cluster identifier.</param>
/// <param name="Group">The replica group.</param>
/// <param name="Configuration">The committed configuration revision.</param>
/// <param name="Applied">The applied log boundary.</param>
/// <param name="Owned">The owned ranges.</param>
/// <param name="Floors">The retry rejection boundaries.</param>
/// <param name="Receipts">The retained operation outcomes.</param>
/// <param name="History">The ordered participant history.</param>
internal sealed record RangeGroupImage(
    Guid Cluster,
    Guid Group,
    ulong Configuration,
    HandoffLogPosition Applied,
    RangeRoute[] Owned,
    RangeRejectionFloor[] Floors,
    GroupIdempotencyRecord[] Receipts,
    ReadOnlyMemory<byte>[] History)
{
    internal RangeQuotaShare? Quota { get; init; }

    internal RangeGrantState[] Grants { get; init; } = [];

    internal RangeReceiptImport[] Imports { get; init; } = [];

    /// <summary>Gets or initializes the attempts whose first seal or unsealed abort replaces discarded chunks with their digest.</summary>
    internal Guid[] SummarizedAttempts { get; init; } = [];

    internal static RangeGroupImage Unpack(ReadOnlySpan<byte> image) => UnpackCore(image, default);

    internal static RangeGroupImage ReadBaseline(ReadOnlyMemory<byte> image) =>
        UnpackCore(image.Span, image.Length >= 4 ? image[4..] : default);

    internal static bool Matches(ReadOnlySpan<byte> image, string group, ulong configuration, ulong index, ulong term)
    {
        try
        {
            var state = Unpack(image);
            return Guid.TryParseExact(group, "N", out var id) && state.Group == id &&
                   state.Configuration == configuration && state.Applied == new HandoffLogPosition(index, term);
        }
        catch (Exception error) when (error is InvalidDataException or ArgumentException or OverflowException or FormatException)
        {
            return false;
        }
    }

    /// <summary>The participant never keeps payload chunks in the in-memory control history.</summary>
    /// <param name="attempt">The transfer attempt identifier.</param>
    /// <returns>The image with the attempt summarized.</returns>
    internal RangeGroupImage Summarize(Guid attempt) =>
        this with { SummarizedAttempts = [.. SummarizedAttempts, attempt] };

    internal byte[] Pack()
    {
        _ = Restore();
        var output = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(output);
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte(RangePartitioner.Version);
        WriteGuid(ref writer, Cluster);
        WriteGuid(ref writer, Group);
        writer.Unsigned(Configuration);
        WritePosition(ref writer, Applied);
        writer.ItemCount(Owned.Length);
        foreach (var route in Owned)
        {
            WriteGuid(ref writer, route.Id);
            writer.Unsigned(route.Epoch);
            RangeRetryCheckpoint.WriteBound(ref writer, route.Start);
            RangeRetryCheckpoint.WriteBound(ref writer, route.End);
        }

        writer.Bytes(RangeRetryCheckpoint.Pack(Floors, Receipts));
        writer.ItemCount(Imports.Length);
        foreach (var import in Imports)
        {
            writer.Unsigned(ulong.CreateChecked(import.Receipt));
            WriteGuid(ref writer, import.Attempt);
            WriteGuid(ref writer, import.Source);
            WritePosition(ref writer, import.Activation);
        }

        writer.Boolean(Quota != null);
        if (Quota is { } quota)
        {
            writer.Unsigned(ulong.CreateChecked(quota.Limit));
            writer.Unsigned(ulong.CreateChecked(quota.Initial));
        }

        writer.Bytes(RangeGrantCheckpoint.Pack(Group, Applied, Grants));
        RangeChargedKeys.Write(ref writer, Grants);
        writer.ItemCount(History.Length);
        foreach (var frame in History)
        {
            if (frame.Length > GroupSnapshotStore.DefaultMaxSnapshotBytes - output.WrittenCount)
                throw new GroupSnapshotTooLargeException("Range snapshot requires a retained WAL prefix.");

            writer.Bytes(frame);
        }

        if (SummarizedAttempts.Length > 0)
        {
            writer.Raw("RCS1"u8);
            writer.ItemCount(SummarizedAttempts.Length);
            foreach (var attempt in SummarizedAttempts)
                WriteGuid(ref writer, attempt);
        }

        return output.WrittenCount <= GroupSnapshotStore.DefaultMaxSnapshotBytes
            ? WireReader.CopyBytes(output.WrittenSpan)
            : throw new GroupSnapshotTooLargeException("Range snapshot exceeds the closed snapshot limit.");
    }

    internal RangeTransferReplay Restore()
    {
        Quota?.Validate(Grants);
        var replay = new RangeTransferReplay(Cluster, Group, Configuration);
        ValidateOwnership();
        var activations = new Dictionary<Guid, RangeTransferRecord>();
        var evidence = new Dictionary<ulong, RangeTransferRecord>();
        RestoreHistory(replay, activations, evidence);
        ValidateSummarizedAttempts(replay);
        ValidateParticipants(replay);

        if (Quota is { Limit: > 0 })
        {
            foreach (var grant in Grants)
                RangeOccupiedMove.VerifyHistory(grant, replay, evidence);
        }

        ValidateReceipts(activations);
        replay.ValidateGeometry(this);
        replay.CompletePrefix(Applied);
        return replay;
    }

    private static RangeGroupImage UnpackCore(ReadOnlySpan<byte> image, ReadOnlyMemory<byte> borrowed)
    {
        if (image.Length > GroupSnapshotStore.DefaultMaxSnapshotBytes || !image.StartsWith("SQR3"u8))
            throw new InvalidDataException("Range image marker missing.");

        var reader = new WireReader(image[4..], borrowed);
        if (reader.Byte() != 1 || reader.Byte() != RangePartitioner.Version)
            throw new InvalidDataException("Incompatible range image.");

        var cluster = ReadGuid(ref reader);
        var group = ReadGuid(ref reader);
        var generation = reader.Unsigned();
        var applied = ReadPosition(ref reader);
        var routes = ReadRoutes(ref reader, group);

        if (!RangeRetryCheckpoint.TryUnpack(reader.Bytes(out _).Span, out var floors, out var receipts))
            throw new InvalidDataException("Invalid range retry image.");

        var count = reader.ItemCount();
        if (count > receipts.Length || count > reader.Remaining / 35)
            throw new InvalidDataException("Truncated receipt origins.");

        var imports = new RangeReceiptImport[count];
        for (var i = 0; i < count; i++)
            imports[i] = new RangeReceiptImport(int.CreateChecked(reader.Unsigned()), ReadGuid(ref reader), ReadGuid(ref reader), ReadPosition(ref reader));

        RangeQuotaShare? quota = reader.Boolean()
            ? new RangeQuotaShare(int.CreateChecked(reader.Unsigned()), int.CreateChecked(reader.Unsigned()))
            : null;
        var grants = RangeGrantCheckpoint.Unpack(group, applied, reader.Bytes(out _).Span);
        RangeChargedKeys.Read(ref reader, grants);
        count = reader.ItemCount();
        if (count > reader.Remaining)
            throw new InvalidDataException("Truncated range history.");

        var history = new ReadOnlyMemory<byte>[count];
        for (var i = 0; i < count; i++)
            history[i] = reader.Bytes(out _);

        var summaries = ReadSummaries(ref reader, history.Length);

        if (reader.Remaining != 0)
            throw new InvalidDataException("Trailing data in range snapshot.");

        var result = new RangeGroupImage(cluster, group, generation, applied, routes, floors, receipts, history)
        {
            Quota = quota,
            Grants = grants,
            Imports = imports,
            SummarizedAttempts = summaries,
        };
        _ = result.Restore();
        return result;
    }

    private static RangeRoute[] ReadRoutes(ref WireReader reader, Guid group)
    {
        var count = reader.ItemCount();
        if (count > reader.Remaining / 19)
            throw new InvalidDataException("Truncated range directory.");

        var routes = new RangeRoute[count];
        for (var i = 0; i < count; i++)
        {
            var id = ReadGuid(ref reader);
            var epoch = reader.Unsigned();
            var start = checked((ulong)RangeRetryCheckpoint.ReadBound(ref reader));
            var end = RangeRetryCheckpoint.ReadBound(ref reader);
            routes[i] = new RangeRoute(id, start, end, group, epoch);
        }

        return routes;
    }

    private static Guid[] ReadSummaries(ref WireReader reader, int historyCount)
    {
        Guid[] summaries = [];
        if (reader.Remaining != 0)
        {
            if (!reader.ReadBytes(4, out _).Span.SequenceEqual("RCS1"u8))
                throw new InvalidDataException("Invalid range snapshot summary marker.");
            var summaryCount = reader.ItemCount();
            if (summaryCount == 0 || summaryCount > historyCount || summaryCount > reader.Remaining / 16)
                throw new InvalidDataException("Truncated range snapshot chunk summaries.");
            summaries = new Guid[summaryCount];
            for (var i = 0; i < summaryCount; i++)
                summaries[i] = ReadGuid(ref reader);
        }

        return summaries;
    }

    private void ValidateOwnership()
    {
        var ids = new HashSet<Guid>();
        UInt128 last = 0;
        if (!Applied.IsValid() || !RangeRejectionFloor.IsOrdered(Floors))
            throw new InvalidDataException("Invalid range snapshot boundary.");

        foreach (var route in Owned)
        {
            if (route.Start < last || route.Owner != Group || route.Id == Guid.Empty || !ids.Add(route.Id) || route.Epoch == 0 ||
                route.End > RangeBoundaryCodec.EndOfSpace || !RangeRejectionFloor.Covers(Floors, route.Start, route.End))
                throw new InvalidDataException("Incomplete range authority or floor coverage.");

            last = route.End;
        }
    }

    private void RestoreHistory(
        RangeTransferReplay replay,
        Dictionary<Guid, RangeTransferRecord> activations,
        Dictionary<ulong, RangeTransferRecord> evidence)
    {
        var pending = new HashSet<Guid>(SummarizedAttempts);
        if (pending.Count != SummarizedAttempts.Length)
            throw new InvalidDataException("Duplicate range snapshot chunk summary.");
        foreach (var frame in History)
        {
            if (RangeGeometryRecord.HasMarker(frame.Span))
            {
                var geometry = RangeGeometryRecord.Decode(frame.Span);
                replay.AppendGeometry(geometry, geometry.Position);
                continue;
            }

            var record = RangeTransferRecord.Decode(frame.Span);
            if (record.Position != Applied && !Applied.Follows(record.Position))
                throw new InvalidDataException("Transfer history exceeds the applied prefix.");

            if (Quota is { Limit: > 0 } && !evidence.TryAdd(record.Position.Index, record))
                throw new InvalidDataException("Duplicate handoff position in quota history.");
            replay.AppendSnapshot(record, pending.Remove(record.Identity.Attempt));
            if (record.Step == RangeTransferStep.Activate)
                activations.Add(record.Identity.Attempt, record);
        }
    }

    private void ValidateSummarizedAttempts(RangeTransferReplay replay)
    {
        foreach (var attempt in SummarizedAttempts)
        {
            if (replay.Latest(attempt) is not { Step: RangeTransferStep.Publish or RangeTransferStep.Abort })
                throw new InvalidDataException("Unfinished range stages must retain their exact payload.");
        }
    }

    private void ValidateParticipants(RangeTransferReplay replay)
    {
        foreach (var record in replay.Participants)
        {
            if (record.Step == RangeTransferStep.Freeze && !Owned.AsSpan().Contains(record.Identity.Parent))
                throw new InvalidDataException("A live source fence requires its exact owned parent.");
            if (record.Step == RangeTransferStep.Publish && record.Identity.Through != null && !replay.IsClosed(record.Identity))
            {
                foreach (var route in Owned)
                {
                    if (route.Start < record.Identity.End && route.End > record.Identity.Start)
                        throw new InvalidDataException("A published prefix cannot grant the target its whole parent.");
                }
            }
        }
    }

    private void ValidateReceipts(Dictionary<Guid, RangeTransferRecord> activations)
    {
        var imported = new HashSet<int>();
        foreach (var import in Imports)
        {
            if (import.Receipt < 0 || import.Receipt >= Receipts.Length || !imported.Add(import.Receipt) ||
                !activations.TryGetValue(import.Attempt, out var transfer) || transfer.Identity.Parent.Owner != import.Source ||
                transfer.Position != import.Activation)
                throw new InvalidDataException("Imported receipt lacks matching activation.");

            var receipt = Receipts[import.Receipt];
            var original = new HandoffLogPosition(receipt.LogIndex, receipt.Term);
            if (!original.IsValid() || !transfer.Freeze.Follows(in original))
                throw new InvalidDataException("Imported outcome must precede the source fence.");
        }

        for (var i = 0; i < Receipts.Length; i++)
        {
            if (imported.Contains(i))
                continue;

            var receipt = Receipts[i];
            var local = new HandoffLogPosition(receipt.LogIndex, receipt.Term);
            if (!local.IsValid() || (local != Applied && !Applied.Follows(in local)))
                throw new InvalidDataException("Receipt has no applied local position.");
        }
    }
}
