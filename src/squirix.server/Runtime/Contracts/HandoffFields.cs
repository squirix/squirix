using System;
using Squirix.Networking.Scurry;

namespace Squirix.Server.Runtime.Contracts;

/// <summary>The shared encoding of provenance and interval bounds used by participant logs and messages.</summary>
internal static class HandoffFields
{
    internal const int ImageChunkBytes = 256 * 1024;
    internal const int MaximumPlannedKeys = 64;

    internal static void WriteGuid(ref WireWriter writer, Guid value)
    {
        Span<byte> bytes = stackalloc byte[16];
        _ = value.TryWriteBytes(bytes, true, out _);
        writer.Raw(bytes);
    }

    internal static Guid ReadGuid(ref WireReader reader) => new(reader.ReadBytes(16, out _).Span, true);

    internal static void WritePosition(ref WireWriter writer, HandoffLogPosition position)
    {
        writer.Unsigned(position.Index);
        writer.Unsigned(position.Term);
    }

    internal static HandoffLogPosition ReadPosition(ref WireReader reader) => new(reader.Unsigned(), reader.Unsigned());

    internal static void WriteOptionalPosition(ref WireWriter writer, HandoffLogPosition? position)
    {
        writer.Boolean(position != null);
        if (position is { } value)
            WritePosition(ref writer, value);
    }

    internal static HandoffLogPosition? ReadOptionalPosition(ref WireReader reader) => reader.Boolean() ? ReadPosition(ref reader) : null;

    internal static void WriteBoundary(ref WireWriter writer, HandoffBoundary? boundary)
    {
        writer.Boolean(boundary != null);
        if (boundary == null)
            return;

        writer.Text(boundary.Namespace);
        writer.Text(boundary.Key);
    }

    internal static HandoffBoundary? ReadBoundary(ref WireReader reader) => reader.Boolean() ? new HandoffBoundary(reader.Text(), reader.Text()) : null;

    internal static void WriteIntent(ref WireWriter writer, HandoffInterval intent)
    {
        writer.Unsigned(ulong.CreateChecked(intent.Slot));
        WriteGuid(ref writer, intent.Source);
        WriteGuid(ref writer, intent.Target);
        writer.Unsigned(intent.Epoch);
        writer.Unsigned(intent.ClaimIndex);
        writer.Unsigned(intent.AttemptIndex);
        WriteBoundary(ref writer, intent.Lower);
        WriteBoundary(ref writer, intent.Upper);
    }

    internal static HandoffInterval ReadIntent(ref WireReader reader) => new(
        int.CreateChecked(reader.Unsigned()),
        ReadGuid(ref reader),
        ReadGuid(ref reader),
        reader.Unsigned(),
        reader.Unsigned(),
        reader.Unsigned(),
        ReadBoundary(ref reader),
        ReadBoundary(ref reader));
}
