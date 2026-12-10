using System;
using System.Buffers.Binary;
using System.Collections.Immutable;
using System.Diagnostics.CodeAnalysis;
using System.Text;

namespace Squirix.Server.Storage.Replication;

/// <summary>Canonical membership records stored separately from cache mutation payloads.</summary>
internal static class ReplicaVotingRecordCodec
{
    private const ushort Version = 0x4351;
    private const int CountOffset = sizeof(ushort) + (2 * sizeof(ulong));
    private const int OldMaskOffset = CountOffset + sizeof(byte);
    private const int NewMaskOffset = OldMaskOffset + sizeof(ulong);
    private const int HeaderSize = NewMaskOffset + sizeof(ulong);
    private const int MaximumNodeIdBytes = ReplicaVotingRecord.MaximumNodeIdLength * 3;

    private static readonly UTF8Encoding Utf8 = new(false, true);

    internal static bool HasMarker(ReadOnlySpan<byte> bytes) =>
        bytes.Length >= sizeof(ushort) && BinaryPrimitives.ReadUInt16LittleEndian(bytes) == Version;

    internal static int Measure(ReplicaVotingRecord record)
    {
        var size = HeaderSize;
        foreach (var member in record.Members)
            size += sizeof(ushort) + Utf8.GetByteCount(member);

        return size;
    }

    internal static byte[] Encode(ReplicaVotingRecord record)
    {
        var bytes = GC.AllocateUninitializedArray<byte>(Measure(record));
        Write(record, bytes);
        return bytes;
    }

    internal static void Write(ReplicaVotingRecord record, Span<byte> bytes)
    {
        BinaryPrimitives.WriteUInt16LittleEndian(bytes, Version);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[2..], record.Index);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[10..], record.Term);
        bytes[CountOffset] = byte.CreateChecked(record.Members.Length);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[OldMaskOffset..], record.Voting.OldVoters);
        BinaryPrimitives.WriteUInt64LittleEndian(bytes[NewMaskOffset..], record.Voting.NewVoters);

        var cursor = HeaderSize;
        foreach (var member in record.Members)
        {
            var count = Utf8.GetBytes(member.AsSpan(), bytes[(cursor + sizeof(ushort))..]);
            BinaryPrimitives.WriteUInt16LittleEndian(bytes[cursor..], ushort.CreateChecked(count));
            cursor += sizeof(ushort) + count;
        }
    }

    internal static bool TryDecode(ReadOnlySpan<byte> bytes, [NotNullWhen(true)] out ReplicaVotingRecord? record)
    {
        record = null;
        if (!HasMarker(bytes) || bytes.Length < HeaderSize)
            return false;

        var count = bytes[CountOffset];
        if (count is < 1 or > ReplicaVotingConfiguration.MaximumSlots)
            return false;

        var members = ImmutableArray.CreateBuilder<string>(count);
        var rest = bytes[HeaderSize..];
        try
        {
            for (var i = 0; i < count; i++)
            {
                if (!TryReadMember(ref rest, out var member))
                    return false;
                members.Add(member);
            }

            if (!rest.IsEmpty)
                return false;

            var voting = new ReplicaVotingConfiguration(
                count,
                BinaryPrimitives.ReadUInt64LittleEndian(bytes[OldMaskOffset..]),
                BinaryPrimitives.ReadUInt64LittleEndian(bytes[NewMaskOffset..]));
            record = new ReplicaVotingRecord(
                BinaryPrimitives.ReadUInt64LittleEndian(bytes[2..]),
                BinaryPrimitives.ReadUInt64LittleEndian(bytes[10..]),
                members.MoveToImmutable(),
                in voting);
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    private static bool TryReadMember(ref ReadOnlySpan<byte> rest, out string member)
    {
        member = string.Empty;
        if (rest.Length < sizeof(ushort))
            return false;

        var length = BinaryPrimitives.ReadUInt16LittleEndian(rest);
        rest = rest[sizeof(ushort)..];
        if (length is < 1 or > MaximumNodeIdBytes || length > rest.Length)
            return false;

        member = Utf8.GetString(rest[..length]);
        rest = rest[length..];
        return true;
    }
}
