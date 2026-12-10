namespace Squirix.Networking.Scurry;

/// <content>Decodes client text payloads for <see cref="CacheValue" />.</content>
internal sealed partial class CacheValue
{
    private static partial object? ReadTextPayload(ref WireReader reader, bool tail) =>
        ClientTextPayloadReader.Read(ref reader, tail);
}
