namespace Squirix.Networking.Scurry;

internal static class ClientTextPayloadReader
{
    internal static string Read(ref WireReader reader, bool tail) => reader.Text(tail);
}
