using System;

namespace Squirix.Server.Storage.Journaling.Abstractions;

/// <summary>Provides the exact entry length before admission and fills the reserved frame slice before enqueue.</summary>
internal interface IJournalEntryWriter
{
    int GetEncodedLength();

    int WriteTo(Span<byte> destination);
}
