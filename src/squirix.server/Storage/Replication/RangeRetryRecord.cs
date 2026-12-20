using System;
using System.Buffers;
using System.IO;
using Squirix.Networking.Scurry;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;
using static Squirix.Server.Runtime.Contracts.HandoffFields;

namespace Squirix.Server.Storage.Replication;

/// <summary>The leader obtains a quorum time bound once. Replicas and recovery only consume the committed cutoff.</summary>
internal sealed record RangeRetryRecord(Guid Cluster, Guid Group, ulong Configuration, HandoffLogPosition Position, long CutoffUtcTicks,
    Guid PreviousBatch = default)
{
    private const byte Collection = 0x81;

    internal static bool HasMarker(ReadOnlySpan<byte> payload) =>
        payload.Length >= 8 && payload.StartsWith("SQR3"u8) && payload[7] == Collection;

    internal byte[] Encode()
    {
        Validate();
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new WireWriter(buffer);
        writer.Raw("SQR3"u8);
        writer.Byte(PreviousBatch == Guid.Empty ? (byte)1 : (byte)2);
        writer.Byte(10);
        writer.Byte(RangePartitioner.Version);
        writer.Byte(Collection);
        WriteGuid(ref writer, Cluster);
        WriteGuid(ref writer, Group);
        writer.Unsigned(Configuration);
        WritePosition(ref writer, Position);
        writer.Signed(CutoffUtcTicks);
        if (PreviousBatch != Guid.Empty)
            WriteGuid(ref writer, PreviousBatch);
        return buffer.WrittenSpan.ToArray();
    }

    internal static RangeRetryRecord Decode(ReadOnlySpan<byte> payload)
    {
        if (!HasMarker(payload) || payload[4] is not (1 or 2) || payload[5] != 10 || payload[6] != RangePartitioner.Version)
            throw new InvalidDataException("Invalid range receipt collection header.");

        var reader = new WireReader(payload[8..]);
        var item = new RangeRetryRecord(ReadGuid(ref reader), ReadGuid(ref reader), reader.Unsigned(), ReadPosition(ref reader), reader.Signed());
        if (payload[4] == 2)
            item = item with { PreviousBatch = ReadGuid(ref reader) };
        if (reader.Remaining != 0 || (payload[4] == 2 && item.PreviousBatch == Guid.Empty))
            throw new InvalidDataException("Trailing receipt collection bytes.");
        item.Validate();
        return item;
    }

    private void Validate()
    {
        if (Cluster == Guid.Empty || Group == Guid.Empty || Cluster == Guid.AllBitsSet || Group == Guid.AllBitsSet ||
            PreviousBatch == Guid.AllBitsSet || Configuration == 0 || !Position.IsValid() || Position.Index <= Configuration ||
            CutoffUtcTicks < DateTime.UnixEpoch.Ticks || CutoffUtcTicks > DateTime.MaxValue.Ticks)
            throw new InvalidDataException("Invalid range receipt collection.");
    }
}
