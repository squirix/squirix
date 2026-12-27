using System;
using System.Runtime.InteropServices;
using Squirix.Server.Attributes;

namespace Squirix.Server.Storage.Journaling.Abstractions;

/// <summary>Writes a prepared entry directly into a frame or forwards an already encoded entry.</summary>
[Immutable]
[StructLayout(LayoutKind.Auto)]
internal readonly struct JournalPutPayload
{
    private readonly IJournalEntryWriter? _prepared;
    private readonly ReadOnlyMemory<byte> _encoded;

    internal JournalPutPayload(IJournalEntryWriter prepared)
    {
        _prepared = prepared;
        Length = prepared.GetEncodedLength();
    }

    private JournalPutPayload(ReadOnlyMemory<byte> encoded)
    {
        _encoded = encoded;
        Length = encoded.Length;
    }

    internal ReadOnlyMemory<byte> Encoded => _prepared == null ? _encoded : throw new InvalidOperationException("The entry has not been encoded.");

    internal int Length { get; }

    internal ISegmentedJournalEntryWriter? Segmented => _prepared as ISegmentedJournalEntryWriter;

    public static implicit operator JournalPutPayload(ReadOnlyMemory<byte> encoded)
    {
        return new JournalPutPayload(encoded);
    }

    public static implicit operator JournalPutPayload(byte[] encoded)
    {
        return new JournalPutPayload(encoded.AsMemory());
    }

    internal void WriteTo(Span<byte> destination)
    {
        if (_prepared == null)
        {
            _encoded.Span.CopyTo(destination);
            return;
        }

        if (_prepared.WriteTo(destination) != destination.Length)
            throw new InvalidOperationException("The journal entry encoded to a length other than the measured one.");
    }
}
