using System;
using System.Threading.Tasks;
using Squirix.Server.Storage.Journaling.Abstractions;
using Squirix.Server.Storage.Journaling.Codec;
using Squirix.Server.Storage.Journaling.Read;

namespace Squirix.Server.Storage.Journaling;

/// <summary>Seals one admitted record before publishing it to the journal ring.</summary>
internal static class JournalAppendEncoder
{
    internal static JournalWorkItem EncodeAppend(JournalRecord record, in EncodeContext context, TaskCompletionSource? ack)
    {
        var length = JournalFraming.FrameTotalLength(context.BodyLength);
        var writer = length > JournalWriteBatchBuffer.DefaultCapacityBytes && record.Operation == JournalOperationKind.Put
            ? record.PutPayload.Segmented
            : null;
        var tail = writer?.ImmutableTail ?? default;
        if (tail.Length <= JournalWriteBatchBuffer.DefaultCapacityBytes)
            tail = default;

        var bufferLength = length - tail.Length;
        var buffer = PayloadBuffer.Rent(bufferLength);
        try
        {
            var frame = buffer.AsSpan(0, bufferLength);
            var body = frame[JournalFrameEnvelope.HeaderSize..^JournalFrameEnvelope.FooterSize];
            if (tail.IsEmpty)
                _ = BinaryJournalCodec.Encode(record, body, in context);
            else
                WritePrefix(record, in context, writer!, body);

            JournalFraming.SealFrame(frame, tail.Span);
            return JournalWorkItem.Append(buffer, length, ack, tail);
        }
        catch
        {
            PayloadBuffer.Release(buffer);
            throw;
        }
    }

    private static void WritePrefix(JournalRecord record, in EncodeContext context, ISegmentedJournalEntryWriter writer, Span<byte> body)
    {
        var offset = BinaryJournalCodec.EncodePutPrefix(record, body, in context);
        if (writer.WritePrefix(body[offset..]) != body.Length - offset)
            throw new InvalidOperationException("The journal entry prefix did not match the measured length.");
    }
}
