using System;
using System.Runtime.InteropServices;
using System.Text.Json;
using Squirix.Server.Attributes;

namespace Squirix.Server.Core;

/// <summary>A structured cache value kept as the UTF-8 JSON bytes the client sent, never parsed or rewritten by the server.</summary>
/// <remarks>The bytes are immutable: the value shares them with the request that carried them and with every response that returns it.</remarks>
[Immutable]
internal sealed class JsonUtf8Value
{
    /// <summary>The bytes the value adds to the heap on top of its JSON text: the value object with its memory reference and the header of the array it points to.</summary>
    internal const int OverheadBytes = 56;

    private JsonUtf8Value(ReadOnlyMemory<byte> bytes)
    {
        Bytes = bytes;
    }

    /// <summary>Gets the JSON text of the value.</summary>
    internal ReadOnlyMemory<byte> Bytes { get; }

    /// <summary>Gets the length of the JSON text in bytes.</summary>
    internal int Length => Bytes.Length;

    /// <summary>Wraps bytes the caller owns and never changes.</summary>
    /// <param name="ownedBytes">The JSON text; the value keeps a reference to it without copying.</param>
    /// <returns>The value.</returns>
    internal static JsonUtf8Value FromOwned(ReadOnlyMemory<byte> ownedBytes) => new(ownedBytes);

    /// <summary>Copies bytes that may be overwritten later, such as a pooled buffer.</summary>
    /// <param name="bytes">The JSON text.</param>
    /// <returns>The value over a copy of the bytes.</returns>
    internal static JsonUtf8Value FromCopy(ReadOnlySpan<byte> bytes)
    {
        var copy = GC.AllocateUninitializedArray<byte>(bytes.Length);
        bytes.CopyTo(copy);
        return new JsonUtf8Value(copy);
    }

    /// <summary>Wraps serializer output, which the value takes over without copying.</summary>
    /// <param name="serialized">The serializer output.</param>
    /// <returns>The value.</returns>
    internal static JsonUtf8Value FromSerialized(byte[] serialized) => FromOwned(serialized);

    /// <summary>Copies the raw text of an object, array or number element without parsing or rewriting it.</summary>
    /// <param name="element">A defined element.</param>
    /// <returns>The value over a copy of the element text.</returns>
    internal static JsonUtf8Value FromElement(JsonElement element) => FromCopy(JsonMarshal.GetRawUtf8Value(element));
}
