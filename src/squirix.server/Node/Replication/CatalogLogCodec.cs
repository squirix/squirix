using System;
using System.IO;
using System.Text.Json;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Storage.Replication;

namespace Squirix.Server.Node.Replication;

/// <summary>Encodes metadata commands independently of data-group mutation records.</summary>
internal static class CatalogLogCodec
{
    private const int MaximumPayloadBytes = 32 * 1024;

    private static ReadOnlySpan<byte> Marker => "SQCL"u8;

    internal static byte[] Encode(CatalogLogCommand command)
    {
        var data = JsonSerializer.SerializeToUtf8Bytes(command, CatalogCheckpointJsonContext.Default.Command);
        return data.Length <= MaximumPayloadBytes
            ? [.. Marker, .. data]
            : throw new InvalidDataException("Catalog log command exceeds the maximum payload size.");
    }

    internal static CatalogLogCommand Decode(in FollowerLogEntry entry)
    {
        var data = entry.PayloadSpan;
        if (!data.StartsWith(Marker) || data.Length - Marker.Length > MaximumPayloadBytes)
            throw new InvalidDataException("Catalog log entry does not carry a metadata command.");

        CatalogLogCommand? command;
        try
        {
            command = JsonSerializer.Deserialize(data[Marker.Length..], CatalogCheckpointJsonContext.Default.Command);
        }
        catch (JsonException exception)
        {
            throw new InvalidDataException("Catalog log command format is invalid.", exception);
        }

        return command is { Version: CatalogLogCommand.CurrentVersion } && command.Index == entry.LogIndex && command.Term == entry.Term
            ? command
            : throw new InvalidDataException("Catalog log command does not match its position or version.");
    }
}
