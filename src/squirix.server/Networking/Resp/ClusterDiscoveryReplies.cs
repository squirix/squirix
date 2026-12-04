using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Security.Cryptography;
using System.Text;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.Networking.Resp;

/// <summary>Builds the primary-only Redis cluster view by grouping all Raft-led ranges at their serving endpoint.</summary>
internal sealed class ClusterDiscoveryReplies
{
    private readonly List<Range> _ranges = [];
    private readonly Primary[] _primaries;

    internal ClusterDiscoveryReplies(ClusterTopologyResponse topology)
    {
        var nodes = new Dictionary<string, ClusterTopologyNode>(StringComparer.Ordinal);
        foreach (var node in CollectionsMarshal.AsSpan(topology.Nodes))
            nodes.Add(node.NodeId, node);

        var leaders = new Dictionary<string, ClusterTopologyNode>(StringComparer.Ordinal);
        foreach (var group in CollectionsMarshal.AsSpan(topology.Groups))
        {
            if (group.LeaderTerm != 0 && nodes.TryGetValue(group.LeaderNodeId, out var node))
                leaders.Add(group.GroupId, node);
        }

        var primaries = new Dictionary<string, Primary>(StringComparer.Ordinal);
        foreach (var range in CollectionsMarshal.AsSpan(topology.Ranges))
        {
            if (!leaders.TryGetValue(range.GroupId, out var owner))
                continue;

            if (!primaries.TryGetValue(owner.NodeId, out var primary))
            {
                primary = new Primary(owner.NodeId, StableId(topology.ClusterId, owner.NodeId), new Uri(owner.RespAddress));
                primaries.Add(owner.NodeId, primary);
            }

            var serving = new Range(range.FirstSlot, range.EndSlot - 1, primary);
            _ranges.Add(serving);
            primary.Ranges.Add(serving);
        }

        _primaries = new Primary[primaries.Count];
        primaries.Values.CopyTo(_primaries, 0);
    }

    internal Response Slots()
    {
        using var output = new ReplyBatch();
        Response.WriteArray(output, _ranges.Count);
        foreach (var range in CollectionsMarshal.AsSpan(_ranges))
        {
            Response.WriteArray(output, 3);
            Response.Integer(range.First).AppendTo(output, false);
            Response.Integer(range.Last).AppendTo(output, false);
            Response.WriteArray(output, 3);
            WriteText(output, range.Owner.Endpoint.IdnHost);
            Response.Integer(range.Owner.Endpoint.Port).AppendTo(output, false);
            WriteText(output, range.Owner.Id);
        }

        return Response.Encoded(output.WrittenMemory.ToArray());
    }

    internal Response Shards(bool resp3)
    {
        using var output = new ReplyBatch();
        Response.WriteArray(output, _primaries.Length);
        foreach (var primary in _primaries)
        {
            Response.WriteMap(output, 2, resp3);
            WriteText(output, "slots");
            Response.WriteArray(output, checked(primary.Ranges.Count * 2));
            foreach (var range in CollectionsMarshal.AsSpan(primary.Ranges))
            {
                Response.Integer(range.First).AppendTo(output, resp3);
                Response.Integer(range.Last).AppendTo(output, resp3);
            }

            WriteText(output, "nodes");
            Response.WriteArray(output, 1);
            WritePrimary(output, primary, resp3);
        }

        return Response.Encoded(output.WrittenMemory.ToArray());
    }

    internal Response Nodes(string self)
    {
        var text = new StringBuilder();
        foreach (var primary in _primaries)
        {
            var address = Address(primary.Endpoint);
            var flags = string.Equals(primary.Node, self, StringComparison.Ordinal) ? "myself,master" : "master";
            _ = text.Append(CultureInfo.InvariantCulture, $"{primary.Id} {address}@0 {flags} - 0 0 0 connected");
            foreach (var range in CollectionsMarshal.AsSpan(primary.Ranges))
            {
                _ = text.Append(CultureInfo.InvariantCulture, $" {range.First}");
                if (range.Last != range.First)
                    _ = text.Append(CultureInfo.InvariantCulture, $"-{range.Last}");
            }

            _ = text.Append('\n');
        }

        return Response.Bulk(Encoding.UTF8.GetBytes(text.ToString()));
    }

    private static string StableId(string cluster, string node)
    {
        Span<byte> hash = stackalloc byte[SHA256.HashSizeInBytes];
        _ = SHA256.HashData(Encoding.UTF8.GetBytes($"{cluster}/{node}"), hash);
        return Convert.ToHexStringLower(hash[..20]);
    }

    private static string Address(Uri endpoint) =>
        string.Create(CultureInfo.InvariantCulture, $"{endpoint.Host}:{endpoint.Port}");

    private static void WritePrimary(ReplyBatch output, Primary primary, bool resp3)
    {
        Response.WriteMap(output, 6, resp3);
        WriteText(output, "id");
        WriteText(output, primary.Id);
        WriteText(output, "endpoint");
        WriteText(output, primary.Endpoint.IdnHost);
        WriteText(output, "port");
        Response.Integer(primary.Endpoint.Port).AppendTo(output, resp3);
        WriteText(output, "tls-port");
        Response.Integer(primary.Endpoint.Port).AppendTo(output, resp3);
        WriteText(output, "role");
        WriteText(output, "master");
        WriteText(output, "health");
        WriteText(output, "online");
    }

    private static void WriteText(ReplyBatch output, string value) => Response.Bulk(Encoding.UTF8.GetBytes(value)).AppendTo(output, false);

    private readonly record struct Range(uint First, uint Last, Primary Owner);

    private sealed class Primary
    {
        internal Primary(string node, string id, Uri address)
        {
            Node = node;
            Id = id;
            Endpoint = address;
        }

        internal string Node { get; }

        internal string Id { get; }

        internal Uri Endpoint { get; }

        internal List<Range> Ranges { get; } = [];
    }
}
