using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text.Json;
using System.Text.Json.Serialization.Metadata;
using System.Threading;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;
using Response = Squirix.Server.Networking.Management.NativeManagementEndpoint.Response;

namespace Squirix.Server.Node.Hosting;

internal static class ClusterHttpResponse
{
    private const string ContentType = "application/json; charset=utf-8";
    private static readonly ClusterJsonContext Json = ClusterJsonContext.Default;

#pragma warning disable MA0045 // Utf8JsonWriter targets a bounded memory buffer without stream I/O.
    internal static Response Create(
        CatalogHostState catalog,
        ClusterHttpQuery request,
        ClusterReadView view,
        ClusterReadAccess access,
        ClusterPageTokens tokens,
        ClusterCapabilities capabilities,
        CancellationToken token)
    {
        if (view.Status != ClusterReadStatus.Success)
            return Refusal(view);

        var state = view.Checkpoint;
        var admission = request.NodeId == null ? null : state?.Membership?.FindAdmission(request.NodeId);
        if ((request.NodeId != null && admission == null) || (view.Groups is { Count: 0 } && request.Collection == ClusterCollection.Group))
            return Error("404 Not Found", "resourceUnknown");
        if (request.Incarnation is { } expected && admission?.Node.Incarnation != expected)
            return Error("409 Conflict", "incarnationMismatch");

        if (string.Equals(request.Resource, "placement", StringComparison.Ordinal) && state?.Ranges?.Metadata.Budget?.Hosts.Length > ClusterCapabilities.ProjectionLimit)
            return Error("422 Unprocessable Content", "projectionTooLarge", state.Revision);

        try
        {
            var buffer = new ClusterResponseBuffer();
            using var writer = new Utf8JsonWriter(buffer);
            WriteEnvelope(writer, catalog, view, request.Query.RequireCatalogQuorum, capabilities);
            if (view.Continuation != null)
                writer.WriteString("continuation", tokens.Encode(view.Continuation));
            if (access == ClusterReadAccess.ReadWithAddresses && string.Equals(request.Resource, "node", StringComparison.Ordinal) && admission != null)
                WriteAddresses(writer, admission.Node);

            writer.WritePropertyName("data");
            if (!WriteData(writer, request, view, admission, capabilities, token))
                return Error("404 Not Found", "resourceUnknown");

            writer.WriteEndObject();
            writer.Flush();
            return new Response("200 OK", ContentType, buffer.Body, true);
        }
        catch (InvalidDataException)
        {
            return Error("422 Unprocessable Content", "projectionTooLarge", state?.Revision);
        }
    }

    internal static Response Error(string status, string code, ulong? revision = null, Guid? correlation = null)
    {
        var buffer = new ClusterResponseBuffer();
        using var writer = new Utf8JsonWriter(buffer);
        writer.WriteStartObject();
        writer.WriteNumber("schemaVersion", 1);
        writer.WriteString("catalogRevision", revision?.ToString(CultureInfo.InvariantCulture));
        writer.WriteStartObject("error");
        writer.WriteString("code", code);
        writer.WriteString("reason", status[4..]);
        writer.WriteString("correlationId", correlation ?? Guid.NewGuid());
        writer.WriteString("retry", code switch
        {
            "revisionChanged" or "notCatalogLeader" => "refresh",
            "overloaded" => "backoff",
            "quorumUnavailable" => "backoff",
            "catalogNotReady" => "backoff",
            _ => "none",
        });
        if (string.Equals(code, "projectionTooLarge", StringComparison.Ordinal))
        {
            writer.WriteStartArray("collections");
            writer.WriteStringValue("/cluster/v1/nodes");
            writer.WriteStringValue("/cluster/v1/groups");
            writer.WriteStringValue("/cluster/v1/ranges");
            writer.WriteEndArray();
        }

        writer.WriteEndObject();
        writer.WriteEndObject();
        writer.Flush();
        return new Response(status, ContentType, buffer.Body, true);
    }

#pragma warning restore MA0045

    private static Response Refusal(ClusterReadView view) => view.Status switch
    {
        ClusterReadStatus.OperationUnknown => Error("404 Not Found", "resourceUnknown", view.Checkpoint?.Revision),
        ClusterReadStatus.ClusterIdMismatch => Error("409 Conflict", "clusterMismatch"),
        ClusterReadStatus.NotCatalogLeader => Error("409 Conflict", "notCatalogLeader"),
        ClusterReadStatus.RevisionChanged => Error("409 Conflict", "revisionChanged", view.Checkpoint?.Revision),
        ClusterReadStatus.ProjectionTooLarge => Error("422 Unprocessable Content", "projectionTooLarge", view.Checkpoint?.Revision),
        ClusterReadStatus.CatalogNotReady => Error("503 Service Unavailable", "catalogNotReady"),
        ClusterReadStatus.QuorumUnavailable => Error("503 Service Unavailable", "quorumUnavailable"),
        ClusterReadStatus.DynamicClusterDisabled => Error("409 Conflict", "incompatibleMode"),
        _ => Error("400 Bad Request", "invalidRequest"),
    };

    private static void WriteAddresses(Utf8JsonWriter writer, CatalogNodeIdentity node)
    {
        writer.WriteStartObject("addresses");
        writer.WriteString("peer", node.PeerAddress.AbsoluteUri);
        writer.WriteString("native", node.NativeAddress.AbsoluteUri);
        writer.WriteString("resp", node.RespAddress.AbsoluteUri);
        writer.WriteEndObject();
    }

    private static void WriteEnvelope(Utf8JsonWriter writer, CatalogHostState catalog, ClusterReadView view, bool confirmed, ClusterCapabilities capabilities)
    {
        var state = view.Checkpoint;
        var map = state?.Ranges;
        var consistency = confirmed ? "confirmed" : "local";
        if (state?.Membership == null)
            consistency = "uninitialized";
        writer.WriteStartObject();
        writer.WriteNumber("schemaVersion", 1);
        writer.WriteString("clusterId", catalog.Manifest.ClusterId);
        writer.WriteString("reportingNodeId", catalog.LocalNodeId);
        writer.WriteString("reportingIncarnation", catalog.LocalIncarnation);
        writer.WriteString("observedAtUtc", TimeProvider.System.GetUtcNow());
        writer.WriteString("consistency", consistency);
        writer.WriteString("catalogRevision", state?.Membership == null ? null : state.Revision.ToString(CultureInfo.InvariantCulture));
        writer.WriteString("rangeRevision", map is { Revision: > 0 } ? map.Revision.ToString(CultureInfo.InvariantCulture) : null);
        writer.WriteBoolean("hasRangeOverlays", map?.Metadata.Overlays.IsEmpty == false);
        writer.WritePropertyName("capabilities");
        JsonSerializer.Serialize(writer, capabilities, Json.ClusterCapabilities);
        writer.WriteStartObject("coverage");
        writer.WriteString("catalog", consistency);
        WriteCoverage(writer, view);
        writer.WriteEndObject();
        writer.WriteStartArray("warnings");
        if (map?.Metadata.Overlays.IsEmpty == false)
            writer.WriteStringValue("partialTransfers");
        writer.WriteEndArray();
        writer.WriteString("eventCursor", view.EventCursor);
    }

    private static void WriteCoverage(Utf8JsonWriter writer, ClusterReadView view)
    {
        if (view.Topology == null && view.Groups == null)
            return;

        var missing = 0;
        var sampled = 0;
        writer.WriteStartArray("missingGroups");
        if (view.Topology?.MetadataGroup is { } metadata)
            Observe(metadata);

        foreach (var group in view.Groups ?? view.Topology!.DataGroups)
            Observe(group);

        writer.WriteEndArray();
        writer.WriteNumber("sampledGroups", sampled);
        writer.WriteBoolean("complete", missing == 0 && view.Checkpoint?.Membership != null);

        void Observe(ReplicaGroup group)
        {
            if (group.LocalReplica == null)
            {
                missing++;
                writer.WriteStartObject();
                writer.WriteString("groupId", group.GroupId?.ToString("D") ?? "metadata");
                writer.WriteString("reason", "localObservationUnavailable");
                writer.WriteEndObject();
            }
            else
            {
                sampled++;
            }
        }
    }

    private static bool WriteData(Utf8JsonWriter writer, ClusterHttpQuery request, ClusterReadView view, CatalogAdmission? admission, ClusterCapabilities capabilities, CancellationToken token)
    {
        var state = view.Checkpoint;
        switch (request.Resource)
        {
            case "operations":
                WriteItems(writer, view.Operations!, Json.ClusterOperation, token);
                break;
            case var _ when request.Collection == ClusterCollection.Operation:
                JsonSerializer.Serialize(writer, view.Operation!, Json.ClusterOperation);
                break;
            case "topology":
                JsonSerializer.Serialize(writer, view.Topology!, Json.ClusterTopology);
                break;
            case "snapshot":
                JsonSerializer.Serialize(writer, new ClusterSnapshot(view.Topology!, state, view.EventCursor!, token), Json.ClusterSnapshot);
                break;
            case "nodes":
                WriteItems(writer, view.Members!, Json.ClusterMember, token);
                break;
            case "groups":
                WriteItems(writer, view.Groups!, Json.ReplicaGroup, token);
                break;
            case "ranges":
                WriteItems(writer, view.Ranges!, Json.ClusterRange, token);
                break;
            case "node":
                JsonSerializer.Serialize(writer, ClusterTopologyReader.ReadMember(admission!, state?.Ranges?.Metadata.Removal?.Request.NodeId), Json.ClusterMember);
                break;
            case "capabilities":
                JsonSerializer.Serialize(writer, capabilities, Json.ClusterCapabilities);
                break;
            case "placement":
            case "placement/host":
                return WritePlacement(writer, state!, admission, token);
            default:
                JsonSerializer.Serialize(writer, view.Groups![0], Json.ReplicaGroup);
                break;
        }

        return true;
    }

    private static void WriteItems<T>(Utf8JsonWriter writer, IReadOnlyList<T> items, JsonTypeInfo<T> type, CancellationToken token)
    {
        writer.WriteStartArray();
        foreach (var item in items)
        {
            token.ThrowIfCancellationRequested();
            JsonSerializer.Serialize(writer, item, type);
        }

        writer.WriteEndArray();
    }

    private static bool WritePlacement(Utf8JsonWriter writer, CatalogCheckpoint state, CatalogAdmission? admission, CancellationToken token)
    {
        if (state.Ranges is not { } ranges)
            return false;

        if (admission == null)
        {
            JsonSerializer.Serialize(writer, new PlacementSnapshot(ranges.Metadata, state.Membership!, token), Json.PlacementSnapshot);
            return true;
        }

        if (ranges.Metadata.Budget is { } budget)
        {
            foreach (var host in budget.Hosts)
            {
                token.ThrowIfCancellationRequested();
                if (host.Incarnation == admission.Node.Incarnation && string.Equals(host.NodeId, admission.Node.NodeId, StringComparison.Ordinal))
                {
                    JsonSerializer.Serialize(writer, new PlacementHostBudget(host), Json.PlacementHostBudget);
                    return true;
                }
            }
        }

        return false;
    }
}
