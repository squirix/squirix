using System;

namespace Squirix.Server.Acorin.Primitives;

/// <summary>A validated key borrowed from the current request and its namespaced lookup hash.</summary>
/// <param name="Bytes">The UTF-8 bytes, valid for the duration of the request.</param>
/// <param name="Hash">The hash shared with native text lookups in the same namespace.</param>
internal readonly record struct SlotUtf8Key(ReadOnlyMemory<byte> Bytes, int Hash)
{
    /// <summary>Gets or initializes the optional destination for a sequential read. Consume the result before reusing it.</summary>
    internal ReadBuffer? Destination { get; init; }
}
