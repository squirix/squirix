using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Globalization;
using System.Text;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Node.Services;

namespace Squirix.Server.Node.Hosting;

internal sealed class ClusterHttpQuery
{
    private static readonly FrozenSet<string> Routes = new[]
    {
        "topology", "snapshot", "nodes", "node", "groups", "ranges", "placement", "placement/host", "capabilities", "operations",
    }.ToFrozenSet(StringComparer.Ordinal);

    private static readonly UTF8Encoding Utf8 = new(false, true);

    private ClusterHttpQuery(string resource, ClusterCollection collection, ClusterPageQuery query, string? nodeId, Guid? incarnation)
    {
        Resource = resource;
        Collection = collection;
        Query = query;
        NodeId = nodeId;
        Incarnation = incarnation;
    }

    internal string Resource { get; }

    internal ClusterCollection Collection { get; }

    internal ClusterPageQuery Query { get; }

    internal string? NodeId { get; }

    internal Guid? Incarnation { get; }

    internal static bool IsKnown(string path) =>
        Routes.Contains(path) ||
        path.StartsWith("groups/", StringComparison.Ordinal) || path.StartsWith("operations/", StringComparison.Ordinal);

    internal static string ResourceName(string path)
    {
        var slash = path.IndexOf('/', StringComparison.Ordinal);
        return slash < 0 || Routes.Contains(path) ? path : path[..slash];
    }

    internal static ClusterWatchQuery? ParseEvents(string? raw, string? lastId, out Guid? cluster)
    {
        cluster = null;
        var fields = ParseFields(raw);
        if (fields == null || !TryId(fields, "clusterId", out cluster))
            return null;

        _ = fields.Remove("cursor", out var cursor);
        if (fields.Count != 0 || (cursor != null && lastId != null && !string.Equals(lastId, cursor, StringComparison.Ordinal)))
            return null;

        cursor ??= lastId;
        return string.IsNullOrEmpty(cursor) ? null : new ClusterWatchQuery { Cursor = cursor };
    }

    internal static ClusterHttpQuery? Parse(string path, string? raw, ClusterPageTokens tokens)
    {
        var fields = ParseFields(raw);
        if (fields == null || !TryId(fields, "clusterId", out var cluster))
            return null;

        _ = fields.Remove("consistency", out var mode);
        var confirmed = string.Equals(mode, "confirmed", StringComparison.Ordinal);
        if (mode != null && !confirmed && !string.Equals(mode, "local", StringComparison.Ordinal))
            return null;

        var collection = CollectionFor(path);
        if (collection is ClusterCollection.Operations or ClusterCollection.Operation)
            return ParseOperations(path, fields, confirmed, cluster, tokens);

        var page = collection is ClusterCollection.Nodes or ClusterCollection.Groups or ClusterCollection.Ranges;
        if (!TryNode(path, fields, out var nodeId, out var incarnation))
            return null;

        Guid? owner = null;
        if (collection == ClusterCollection.Ranges && !TryId(fields, "groupId", out owner))
            return null;

        Guid? group = null;
        if (collection == ClusterCollection.Group && !TryGroup(path, out group))
            return null;

        var query = Options(fields, page, confirmed, cluster, owner, group, tokens);
        return query == null ? null : new ClusterHttpQuery(path, collection, query, nodeId, incarnation);
    }

    private static ClusterCollection CollectionFor(string path) => path switch
    {
        "topology" => ClusterCollection.Topology,
        "snapshot" => ClusterCollection.Snapshot,
        "nodes" => ClusterCollection.Nodes,
        "groups" => ClusterCollection.Groups,
        "ranges" => ClusterCollection.Ranges,
        "operations" => ClusterCollection.Operations,
        _ when path.StartsWith("operations/", StringComparison.Ordinal) => ClusterCollection.Operation,
        _ when path.StartsWith("groups/", StringComparison.Ordinal) => ClusterCollection.Group,
        _ => ClusterCollection.Details,
    };

    private static ClusterPageQuery? Options(
        Dictionary<string, string> fields,
        bool page,
        bool confirmed,
        Guid? cluster,
        Guid? owner,
        Guid? group,
        ClusterPageTokens tokens)
    {
        var limit = 100;
        if (page && fields.Remove("limit", out var size) && !int.TryParse(size, NumberStyles.None, CultureInfo.InvariantCulture, out limit))
            return null;

        ulong? revision = null;
        if (page && fields.Remove("expectedCatalogRevision", out var expected))
        {
            if (!ulong.TryParse(expected, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed))
                return null;

            revision = parsed;
        }

        ClusterContinuation? cursor = null;
        if (page && fields.Remove("continuation", out var token))
        {
            cursor = tokens.Decode(token);
            if (cursor == null)
                return null;
        }

        var query = new ClusterPageQuery
        {
            ExpectedClusterId = cluster,
            RequireCatalogQuorum = confirmed,
            ExpectedCatalogRevision = revision,
            OwnerGroupId = owner,
            GroupId = group,
            Limit = limit,
            Continuation = cursor,
        };
        return fields.Count == 0 ? query : null;
    }

    private static ClusterHttpQuery? ParseOperations(string path, Dictionary<string, string> fields, bool confirmed, Guid? cluster, ClusterPageTokens tokens)
    {
        var single = path.StartsWith("operations/", StringComparison.Ordinal);
        ClusterOperationKind? kind = null;
        Guid? id = null;
        Guid? target = null;
        if (single)
        {
            if (fields.ContainsKey("limit") || fields.ContainsKey("continuation"))
                return null;
        }
        else if (!TryKind(fields, out kind) || !TryId(fields, "operationId", out id) || !TryId(fields, "targetGroupId", out target))
        {
            return null;
        }

        var page = Options(fields, true, confirmed, cluster, null, null, tokens);
        if (page == null)
            return null;

        var query = new ClusterPageQuery
        {
            ExpectedClusterId = cluster,
            RequireCatalogQuorum = confirmed,
            ExpectedCatalogRevision = page.ExpectedCatalogRevision,
            Limit = page.Limit,
            Continuation = page.Continuation,
            OperationKind = kind,
            OperationId = id,
            TargetGroupId = target,
            OperationKey = single ? OperationKey.Decode(path["operations/".Length..]) : null,
        };
        return new ClusterHttpQuery(path, CollectionFor(path), query, null, null);
    }

    private static bool TryKind(Dictionary<string, string> fields, out ClusterOperationKind? kind)
    {
        kind = null;
        if (!fields.Remove("kind", out var value))
            return true;

        if (!Enum.TryParse<ClusterOperationKind>(value, true, out var parsed) || !string.Equals(Enum.GetName(parsed), value, StringComparison.OrdinalIgnoreCase))
            return false;

        kind = parsed;
        return true;
    }

    private static Dictionary<string, string>? ParseFields(string? raw)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        if (raw == null)
            return result;

        if (raw.Length is 0 or > 4096)
            return null;

        foreach (var range in raw.AsSpan().Split('&'))
        {
            var part = raw[range];
            var separator = part.IndexOf('=', StringComparison.Ordinal);
            if (separator <= 0 || separator == part.Length - 1 || Decode(part.AsSpan(separator + 1)) is not { } value || !result.TryAdd(part[..separator], value))
                return null;
        }

        return result;
    }

    private static string? Decode(ReadOnlySpan<char> value)
    {
        Span<byte> bytes = stackalloc byte[4096];
        var count = 0;
        var i = 0;
        while (i < value.Length)
        {
            if (value[i] == '%')
            {
                if (i + 2 >= value.Length || !byte.TryParse(value.Slice(i + 1, 2), NumberStyles.AllowHexSpecifier, CultureInfo.InvariantCulture, out bytes[count++]))
                    return null;

                i += 3;
            }
            else if (char.IsAsciiLetterOrDigit(value[i]) || value[i] is '-' or '_' or '.' or '~')
            {
                bytes[count++] = byte.CreateChecked(value[i++]);
            }
            else
            {
                return null;
            }
        }

        try
        {
            return Utf8.GetString(bytes[..count]);
        }
        catch (DecoderFallbackException)
        {
            return null;
        }
    }

    private static bool TryNode(string path, Dictionary<string, string> fields, out string? nodeId, out Guid? incarnation)
    {
        nodeId = null;
        incarnation = null;
        var required = string.Equals(path, "node", StringComparison.Ordinal) || string.Equals(path, "placement/host", StringComparison.Ordinal);
        return !required || (fields.Remove("nodeId", out nodeId) && CatalogNodeIdentity.IsValidNodeId(nodeId) && TryId(fields, "incarnation", out incarnation));
    }

    private static bool TryGroup(string path, out Guid? id)
    {
        id = null;
        return string.Equals(path, "groups/metadata", StringComparison.Ordinal) || TryGuid(path[7..], out id);
    }

    private static bool TryGuid(string value, out Guid? id)
    {
        id = Guid.TryParseExact(value, "D", out var parsed) && parsed != Guid.Empty && value.Length == 36 ? parsed : null;
        return id != null;
    }

    private static bool TryId(Dictionary<string, string> fields, string name, out Guid? id)
    {
        id = null;
        return !fields.Remove(name, out var value) || TryGuid(value, out id);
    }
}
