namespace Squirix.Networking.Scurry;

/// <content>Decodes server text payloads for <see cref="CacheValue" />.</content>
internal sealed partial class CacheValue
{
    private static partial object? ReadTextPayload(ref WireReader reader, bool tail) =>
        TextPayloadReader.Read(ref reader, tail);
}
