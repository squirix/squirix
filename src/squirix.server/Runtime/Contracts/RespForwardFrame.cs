using System;
using System.Buffers.Text;
using System.IO;
using System.Text;
using Squirix.Networking.Scurry;
using Squirix.Server.Core;
using Squirix.Transport.Wire;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>One authenticated peer hop carrying one command for the fixed RESP namespace.</summary>
internal sealed class RespForwardFrame : WireMessage
{
    internal const int MaxFrameBytes = EntryLimits.MaxRespBulkBytes + (16 * 1024);
    internal const int MaxArguments = AtomicSlotContract.MaximumKeys + 1;
    private const int ConnectionLimit = 128;
    private const int TokenLimit = ConnectionAuthenticationProtocol.MaximumTokenBytes;
    private const int EnvelopeLimit = MaxFrameBytes + TokenLimit + ConnectionLimit + 256;

    internal static WireParser<RespForwardFrame> Parser { get; } = new(Read);

    internal required ClusterDirectHint Hint { get; init; }

    internal required string OperationId { get; init; }

    internal required string ConnectionId { get; init; }

    internal required string? Credential { get; init; }

    internal required long DeadlineUtcTicks { get; init; }

    internal required byte[] Command { get; init; }

    internal static bool ReadBulk(ref ReadOnlySpan<byte> bytes)
    {
        if (!TryReadNumber(ref bytes, "$"u8[0], EntryLimits.MaxRespBulkBytes, out var length) ||
            bytes.Length < length + 2 || !bytes[length..].StartsWith("\r\n"u8))
            return false;

        bytes = bytes[(length + 2)..];
        return true;
    }

    internal static byte[] ReadPayload(ref WireReader reader)
    {
        var length = reader.Count();
        if (length is 0 or > MaxFrameBytes || length != reader.Remaining)
            throw Invalid();

        var bytes = reader.ReadBytes(length, out var owned);
        return owned ?? bytes.ToArray();
    }

    internal override void Encode(ref WireWriter writer)
    {
        Validate();
        writer.Raw("SQR3"u8);
        writer.Byte(1);
        writer.Byte("F"u8[0]);
        writer.Byte(1);
        writer.Raw("resp"u8);
        writer.Text(Hint.GroupId);
        writer.Unsigned(Hint.Epoch);
        writer.Unsigned(Hint.Term);
        writer.Boolean(Hint.Asking);
        Hint.Range!.Encode(ref writer);
        writer.Text(OperationId);
        writer.Text(ConnectionId);
        writer.Text(Credential ?? string.Empty);
        writer.Signed(DeadlineUtcTicks);
        writer.Bytes(Command);
    }

    private static RespForwardFrame Read(ref WireReader reader)
    {
        if (reader.Remaining > EnvelopeLimit || !reader.ReadBytes(4, out _).Span.SequenceEqual("SQR3"u8) ||
            reader.Byte() != 1 || reader.Byte() != "F"u8[0] || reader.Byte() != 1 ||
            !reader.ReadBytes(4, out _).Span.SequenceEqual("resp"u8))
            throw Invalid();

        var hint = new ClusterDirectHint(ReadAscii(ref reader, 32), reader.Unsigned(), reader.Unsigned(), reader.Boolean());
        hint = hint with { Range = NativeRangeStamp.Read(ref reader, hint.Asking) };
        var operation = ReadAscii(ref reader, 32);
        var connection = ReadAscii(ref reader, ConnectionLimit);
        var credential = ReadAscii(ref reader, TokenLimit);
        var frame = new RespForwardFrame
        {
            Hint = hint,
            OperationId = operation,
            ConnectionId = connection,
            Credential = credential.Length == 0 ? null : credential,
            DeadlineUtcTicks = reader.Signed(),
            Command = ReadPayload(ref reader),
        };
        frame.Validate();
        return frame;
    }

    private static string ReadAscii(ref WireReader reader, int limit)
    {
        var length = reader.Count();
        if (length > limit)
            throw Invalid();

        var data = reader.ReadBytes(length, out _).Span;
        return Ascii.IsValid(data) ? Encoding.ASCII.GetString(data) : throw Invalid();
    }

    private static bool TryReadNumber(ref ReadOnlySpan<byte> bytes, byte prefix, int maximum, out int value)
    {
        value = 0;
        if (bytes.Length < 4 || bytes[0] != prefix || !char.IsAsciiDigit(Convert.ToChar(bytes[1])) ||
            !Utf8Parser.TryParse(bytes[1..], out value, out var consumed) || value > maximum ||
            consumed > 7 || (consumed > 1 && bytes[1] == "0"u8[0]) || !bytes[(consumed + 1)..].StartsWith("\r\n"u8))
            return false;

        bytes = bytes[(consumed + 3)..];
        return true;
    }

    private static InvalidDataException Invalid() => new("Invalid RESP forwarding frame.");

    private void Validate()
    {
        if (Hint.Range is not { Configuration: > 0, ClearRevision: 0 } range ||
            range.Cluster == Guid.Empty || range.RangeId == Guid.Empty || Hint.Asking != (range.Attempt != Guid.Empty) ||
            Hint.Term < 2 || Hint.Epoch == 0 || !Guid.TryParseExact(Hint.GroupId, "N", out var group) ||
            group == Guid.Empty || group == Guid.AllBitsSet || !string.Equals(group.ToString("N"), Hint.GroupId, StringComparison.Ordinal) ||
            (OperationId.Length != 0 && !WireReader.IsCompactId(OperationId)) ||
            ConnectionId.Length is 0 or > ConnectionLimit || !Ascii.IsValid(ConnectionId) ||
            (Credential != null && (Credential.Length is 0 or > TokenLimit || !Ascii.IsValid(Credential))) ||
            DeadlineUtcTicks <= 0 || DeadlineUtcTicks > DateTime.MaxValue.Ticks ||
            Command.Length is 0 or > MaxFrameBytes)
            throw Invalid();

        ReadOnlySpan<byte> bytes = Command;
        if (!TryReadNumber(ref bytes, "*"u8[0], MaxArguments, out var count) || count == 0)
            throw Invalid();

        for (var i = 0; i < count; i++)
        {
            if (!ReadBulk(ref bytes))
                throw Invalid();
        }

        if (!bytes.IsEmpty)
            throw Invalid();
    }
}
