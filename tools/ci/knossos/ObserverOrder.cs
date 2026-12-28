using System.Text.Json;

namespace Squirix.Tools;

internal static class ObserverOrder
{
    internal static JsonElement Stamp(JsonElement row) => row[row.GetArrayLength() - 1];

    internal static long Invoke(JsonElement row) => Stamp(row)[2].GetInt64();

    internal static long Response(JsonElement row) => Stamp(row)[3].GetInt64();

    internal static string Operation(JsonElement row) => Stamp(row)[1].GetString()!;
}
