using System;

namespace Squirix.Server.Storage.Journaling.Abstractions;

/// <summary>Exposes only immutable, non-pooled value bytes that remain valid after the producer returns.</summary>
internal interface ISegmentedJournalEntryWriter : IJournalEntryWriter
{
    ReadOnlyMemory<byte> ImmutableTail { get; }

    int WritePrefix(Span<byte> destination);
}
