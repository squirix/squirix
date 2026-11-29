using System.Buffers;
using System.IO;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Tools;

/// <summary>Writes readable JSON evidence without reflection-based serialization.</summary>
internal static class ToolJson
{
    /// <summary>Writes a JSON document to the selected artifact path.</summary>
    /// <param name="path">The JSON output file.</param>
    /// <param name="document">The evidence to serialize.</param>
    /// <param name="cancellationToken">Cancels the file write.</param>
    /// <returns>A task that completes when the document has been written.</returns>
    internal static async Task WriteAsync(string path, JsonNode document, CancellationToken cancellationToken)
    {
        var buffer = new ArrayBufferWriter<byte>();
        var writer = new Utf8JsonWriter(buffer, new JsonWriterOptions { Indented = true });
        await using (writer.ConfigureAwait(false))
            document.WriteTo(writer);

        await File.WriteAllBytesAsync(path, buffer.WrittenMemory, cancellationToken).ConfigureAwait(false);
    }
}
