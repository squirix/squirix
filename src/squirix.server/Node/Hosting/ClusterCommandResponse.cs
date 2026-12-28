using System;
using System.Globalization;
using System.Text.Json;
using Squirix.Server.Clustering;
using Squirix.Server.Node.Services;
using Response = Squirix.Server.Networking.Management.NativeManagementEndpoint.Response;

namespace Squirix.Server.Node.Hosting;

internal static class ClusterCommandResponse
{
    internal static Response Error(int status, Guid correlation) => status switch
    {
        400 => ClusterHttpResponse.Error("400 Bad Request", "invalidRequest", null, correlation),
        401 => ClusterHttpResponse.Error("401 Unauthorized", "authenticationRequired", null, correlation),
        403 => ClusterHttpResponse.Error("403 Forbidden", "forbidden", null, correlation),
        405 => ClusterHttpResponse.Error("405 Method Not Allowed", "methodNotAllowed", null, correlation),
        409 => ClusterHttpResponse.Error("409 Conflict", "capabilityUnavailable", null, correlation),
        413 => ClusterHttpResponse.Error("413 Content Too Large", "requestTooLarge", null, correlation),
        415 => ClusterHttpResponse.Error("415 Unsupported Media Type", "unsupportedMediaType", null, correlation),
        429 => ClusterHttpResponse.Error("429 Too Many Requests", "overloaded", null, correlation),
        _ => throw new ArgumentOutOfRangeException(nameof(status)),
    };

#pragma warning disable MA0045 // The writer targets bounded memory, not a stream.
    internal static Response Create(CommandResult result, Guid correlation)
    {
        var status = Status(result.Code);
        var code = Code(result.Code);
        var retry = Retry(result);
        var buffer = new ClusterResponseBuffer();
        using var writer = new Utf8JsonWriter(buffer);
        writer.WriteStartObject();
        writer.WriteNumber("schemaVersion", 1);
        writer.WriteString("correlationId", correlation);
        writer.WriteString("outcome", JsonNamingPolicy.CamelCase.ConvertName(Enum.GetName(result.Outcome)!));
        writer.WriteString("code", code);
        writer.WriteString("retry", retry);
        writer.WriteString("clusterId", result.ClusterId?.ToString("D"));
        writer.WriteString("catalogRevision", result.CatalogRevision?.ToString(CultureInfo.InvariantCulture));
        writer.WriteString("changeRevision", result.ChangeRevision?.ToString(CultureInfo.InvariantCulture));
        if (result.Operation is { } operation)
        {
            writer.WriteString("operationRef", operation.OperationRef);
            writer.WriteString("groupId", (operation.GroupId ?? operation.TargetGroupId)?.ToString("D"));
            writer.WritePropertyName("operation");
            JsonSerializer.Serialize(writer, operation, ClusterJsonContext.Default.Operation);
        }

        if (result.RemovalStatus is { } removal)
        {
            writer.WritePropertyName("removalStatus");
            JsonSerializer.Serialize(writer, removal, ClusterJsonContext.Default.SquirixNodeRemovalStatus);
        }

        if (!result.IsSuccess)
        {
            writer.WriteStartObject("error");
            writer.WriteString("code", code);
            writer.WriteString("reason", status[4..]);
            writer.WriteString("correlationId", correlation);
            writer.WriteString("retry", retry);
            writer.WriteEndObject();
        }

        writer.WriteEndObject();
        writer.Flush();
        var location = result.Outcome == CommandOutcome.Accepted ? "/cluster/v1/operations/" + result.Operation!.OperationRef : null;
        return new Response(status, "application/json; charset=utf-8", buffer.Body, true, location);
    }
#pragma warning restore MA0045

    private static string Code(CommandCode code) => code switch
    {
        CommandCode.ClusterIdMismatch => "clusterMismatch",
        CommandCode.InvalidIdentity => "incarnationMismatch",
        CommandCode.OperationConflict => "conflictingOperation",
        CommandCode.Unknown => "outcomeUnknown",
        _ => JsonNamingPolicy.CamelCase.ConvertName(Enum.GetName(code)!),
    };

    private static string Retry(CommandResult result) => result.Code switch
    {
        CommandCode.Unknown or CommandCode.Accepted or CommandCode.Blocked => "readStatus",
        CommandCode.RevisionChanged or CommandCode.PolicyRevisionChanged or CommandCode.NotCatalogLeader => "refresh",
        CommandCode.CatalogNotReady or CommandCode.QuorumUnavailable or CommandCode.PlacementBusy => "backoff",
        _ => "none",
    };

    private static string Status(CommandCode code) => code switch
    {
        CommandCode.Applied or CommandCode.Unchanged or CommandCode.Completed => "200 OK",
        CommandCode.Accepted or CommandCode.Blocked => "202 Accepted",
        CommandCode.InvalidRequest => "400 Bad Request",
        CommandCode.Unknown or CommandCode.CatalogNotReady or CommandCode.QuorumUnavailable => "503 Service Unavailable",
        CommandCode.InvalidBudget or CommandCode.InvalidPolicy or CommandCode.InsufficientDataCapacity or
            CommandCode.NoMetadataReplacement or CommandCode.ChangeRefused => "422 Unprocessable Content",
        _ => "409 Conflict",
    };
}
