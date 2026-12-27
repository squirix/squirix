using System;
using System.Globalization;
using System.Text.Json;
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
    internal static Response Create(ClusterCommandResult result, Guid correlation)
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
            JsonSerializer.Serialize(writer, operation, ClusterJsonContext.Default.ClusterOperation);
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
        var location = result.Outcome == ClusterCommandOutcome.Accepted ? "/cluster/v1/operations/" + result.Operation!.OperationRef : null;
        return new Response(status, "application/json; charset=utf-8", buffer.Body, true, location);
    }
#pragma warning restore MA0045

    private static string Code(ClusterCommandCode code) => code switch
    {
        ClusterCommandCode.ClusterIdMismatch => "clusterMismatch",
        ClusterCommandCode.InvalidIdentity => "incarnationMismatch",
        ClusterCommandCode.OperationConflict => "conflictingOperation",
        ClusterCommandCode.Unknown => "outcomeUnknown",
        _ => JsonNamingPolicy.CamelCase.ConvertName(Enum.GetName(code)!),
    };

    private static string Retry(ClusterCommandResult result) => result.Code switch
    {
        ClusterCommandCode.Unknown or ClusterCommandCode.Accepted or ClusterCommandCode.Blocked => "readStatus",
        ClusterCommandCode.RevisionChanged or ClusterCommandCode.PolicyRevisionChanged or ClusterCommandCode.NotCatalogLeader => "refresh",
        ClusterCommandCode.CatalogNotReady or ClusterCommandCode.QuorumUnavailable or ClusterCommandCode.PlacementBusy => "backoff",
        _ => "none",
    };

    private static string Status(ClusterCommandCode code) => code switch
    {
        ClusterCommandCode.Applied or ClusterCommandCode.Unchanged or ClusterCommandCode.Completed => "200 OK",
        ClusterCommandCode.Accepted or ClusterCommandCode.Blocked => "202 Accepted",
        ClusterCommandCode.InvalidRequest => "400 Bad Request",
        ClusterCommandCode.Unknown or ClusterCommandCode.CatalogNotReady or ClusterCommandCode.QuorumUnavailable => "503 Service Unavailable",
        ClusterCommandCode.InvalidBudget or ClusterCommandCode.InvalidPolicy or ClusterCommandCode.InsufficientDataCapacity or
            ClusterCommandCode.NoMetadataReplacement or ClusterCommandCode.ChangeRefused => "422 Unprocessable Content",
        _ => "409 Conflict",
    };
}
