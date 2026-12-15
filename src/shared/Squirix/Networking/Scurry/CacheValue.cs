namespace Squirix.Networking.Scurry;

/// <content>Decodes server text payloads for <see cref="CacheValue" />.</content>
internal sealed partial class CacheValue
{
    /// <summary>Gets the JSON backing array when the payload covers it from start to finish.</summary>
    internal byte[]? OwnedJsonValue =>
        KindCase == KindOneofCase.JsonUtf8 && _reference is byte[] bytes && (_bits == WireByteRange.OwnedArray || _bits == bytes.Length)
            ? bytes
            : null;

    private static partial object? ReadTextPayload(ref WireReader reader, bool tail) =>
        TextPayloadReader.Read(ref reader, tail);
}
