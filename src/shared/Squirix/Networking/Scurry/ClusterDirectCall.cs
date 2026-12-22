using System;
using System.IO;
using System.Runtime.CompilerServices;

namespace Squirix.Networking.Scurry;

/// <summary>Envelops one regular native command with the client's routing coordinates.</summary>
internal sealed class ClusterDirectCall : WireMessage
{
    internal static WireParser<ClusterDirectCall> Parser { get; } = new(Read);

    internal required BinaryOperation Operation { get; init; }

    internal required ClusterDirectHint Hint { get; init; }

    internal WireMessage? PayloadMessage { get; init; }

    internal ReadOnlyMemory<byte> Body { get; init; }

    internal override void Encode(ref WireWriter writer)
    {
        if (Hint.Range is not { } range)
            throw new InvalidDataException("A native route requires range coordinates.");
        writer.Byte(2);
        writer.UInt32(uint.CreateChecked(Unsafe.BitCast<BinaryOperation, int>(Operation)));
        writer.Text(Hint.GroupId);
        writer.Unsigned(Hint.Epoch);
        writer.Unsigned(Hint.Term);
        writer.Boolean(Hint.Asking);
        range.Encode(ref writer);
        if (PayloadMessage is { } payload)
            payload.Encode(ref writer);
        else
            writer.Raw(Body.Span);
    }

    private static ClusterDirectCall Read(ref WireReader reader)
    {
        if (reader.Byte() != 2)
            throw new InvalidDataException("Unsupported native cluster call version.");

        var operation = Unsafe.BitCast<uint, BinaryOperation>(reader.UInt32());
        var hint = new ClusterDirectHint(reader.Text(), reader.Unsigned(), reader.Unsigned(), reader.Boolean());
        hint = hint with { Range = NativeRangeStamp.Read(ref reader, hint.Asking) };
        var supported = operation is (>= BinaryOperation.SetEntry and <= BinaryOperation.RefreshDistributed) or BinaryOperation.AtomicRemove;
        var valid = supported &&
            hint.Epoch != 0 && hint.Term >= 2 && Guid.TryParseExact(hint.GroupId, "N", out var group) && group != Guid.Empty;
        return valid
            ? new ClusterDirectCall { Operation = operation, Hint = hint, Body = reader.TailBytes(out _) }
            : throw new InvalidDataException("Invalid native cluster call.");
    }
}
