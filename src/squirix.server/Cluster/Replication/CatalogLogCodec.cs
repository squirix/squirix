using System;
using System.Diagnostics.CodeAnalysis;
using System.IO;
using System.Text.Json;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Cluster.Replication;

/// <summary>Encodes metadata commands independently of data-group mutation records.</summary>
internal static class CatalogLogCodec
{
    private const int MaximumPayloadBytes = 32 * 1024;

    private static ReadOnlySpan<byte> Marker => "SQCL"u8;

    internal static bool HasMarker(ReadOnlySpan<byte> bytes) => bytes.StartsWith(Marker);

    internal static byte[] Encode(CatalogLogCommand command)
    {
        var data = JsonSerializer.SerializeToUtf8Bytes(command, CatalogCheckpointJsonContext.Default.Command);
        return data.Length <= MaximumPayloadBytes
            ? [.. Marker, .. data]
            : throw new InvalidDataException("Catalog log command exceeds the maximum payload size.");
    }

    internal static CatalogLogCommand Decode(in FollowerLogEntry entry) =>
        TryDecode(in entry, out var command)
            ? command
            : throw new InvalidDataException("Catalog log command has an invalid format, position or version.");

    internal static bool TryDecode(in FollowerLogEntry entry, [NotNullWhen(true)] out CatalogLogCommand? command)
    {
        command = null;
        var data = entry.PayloadSpan;
        if (!HasMarker(data) || data.Length - Marker.Length > MaximumPayloadBytes)
            return false;

        try
        {
            var decoded = JsonSerializer.Deserialize(data[Marker.Length..], CatalogCheckpointJsonContext.Default.Command);
            if (decoded is not { Version: CatalogLogCommand.CurrentVersion or CatalogLogCommand.RangeVersion } ||
                decoded.Index != entry.LogIndex || decoded.Term != entry.Term ||
                (decoded.Version == CatalogLogCommand.RangeVersion && !decoded.HasShape()))
                return false;

            command = decoded;
            return true;
        }
        catch (JsonException)
        {
            return false;
        }
    }
}
