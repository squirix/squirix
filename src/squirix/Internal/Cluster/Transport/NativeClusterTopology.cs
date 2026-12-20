using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.Runtime.InteropServices;
using Squirix.Networking.Scurry;
using Squirix.Transport;
using Squirix.Transport.Wire;

namespace Squirix.Internal.Cluster.Transport;

/// <summary>A validated, complete catalog and the data leader hints that were available when it was read.</summary>
internal sealed partial class NativeClusterTopology
{
    private readonly RangeView? _view;
    private readonly ClusterTopologyRange[] _ranges;
    private readonly FrozenDictionary<string, Group> _groups;
    private readonly FrozenDictionary<string, Uri> _nodes;
    private readonly FrozenSet<Uri> _endpoints;

    private NativeClusterTopology(
        Guid cluster,
        ulong revision,
        ClusterTopologyRange[] ranges,
        FrozenDictionary<string, Group> groups,
        FrozenDictionary<string, Uri> nodes,
        FrozenSet<Uri> endpoints,
        RangeView? view = null)
    {
        Cluster = cluster;
        Revision = revision;
        _ranges = ranges;
        _groups = groups;
        _nodes = nodes;
        _endpoints = endpoints;
        _view = view;
    }

    internal Guid Cluster { get; }
    internal ulong Revision { get; }
    internal ImmutableArray<Uri> Endpoints => _nodes.Values;

    internal static NativeClusterTopology Parse(ClusterTopologyResponse response)
    {
        if (response.Version is not (1 or 2) || !Guid.TryParseExact(response.ClusterId, "N", out var cluster) || cluster == Guid.Empty || response.Revision == 0)
            throw InvalidTopology();

        var nodes = ReadNodes(response.Nodes);
        var groups = ReadGroups(response.Groups, nodes);
        if (response.Version == 2)
            return new NativeClusterTopology(
                cluster, response.Revision, [], groups.ToFrozenDictionary(StringComparer.Ordinal), nodes.ToFrozenDictionary(StringComparer.Ordinal),
                nodes.Values.ToFrozenSet(), RangeView.Parse(response, cluster, groups));

        var ranges = new ClusterTopologyRange[response.Ranges.Count];
        response.Ranges.CopyTo(ranges);
        uint next = 0;
        foreach (var range in ranges)
        {
            if (range.FirstSlot != next || range.EndSlot <= next || range.EndSlot > RedisHashSlot.Count || range.Epoch == 0 || !groups.ContainsKey(range.GroupId))
                throw InvalidTopology();

            next = range.EndSlot;
        }

        return next == RedisHashSlot.Count
            ? new NativeClusterTopology(
                cluster, response.Revision, ranges, groups.ToFrozenDictionary(StringComparer.Ordinal), nodes.ToFrozenDictionary(StringComparer.Ordinal), nodes.Values.ToFrozenSet())
            : throw InvalidTopology();
    }

    internal bool ContainsEndpoint(Uri address) => _endpoints.Contains(address);

    internal string GroupFor(int slot) => Find(slot).GroupId;

    internal Uri? LeaderFor(string group) => _groups.GetValueOrDefault(group)?.Leader;

    internal string[] ServingGroups()
    {
        var groups = new HashSet<string>(StringComparer.Ordinal);
        foreach (var range in _ranges)
            _ = groups.Add(range.GroupId);
        _view?.AddServingGroups(groups);

        var ordered = new string[groups.Count];
        groups.CopyTo(ordered);
        Array.Sort(ordered, StringComparer.Ordinal);
        return ordered;
    }

    internal NativeClusterRoute? RouteFor(int slot)
    {
        var range = Find(slot);
        var group = _groups[range.GroupId];
        return group.Leader is { } leader ? new NativeClusterRoute(leader, new ClusterDirectHint(range.GroupId, range.Epoch, group.Term)) : null;
    }

    internal NativeClusterRoute? PointRouteFor(int slot, int fences)
    {
        var stable = RouteFor(slot);
        if (stable != null && (fences < 2 || (fences & 1) != 0))
            return stable;

        // A leaderless or repeatedly fenced owner may have missed a published prefix. Ask another leader for a redirect.
        var range = Find(slot);
        foreach (var (id, group) in _groups)
        {
            if (group.Leader is { } leader && leader != stable?.Address && !string.Equals(id, range.GroupId, StringComparison.Ordinal))
                return new NativeClusterRoute(leader, new ClusterDirectHint(id, range.Epoch, group.Term));
        }

        return stable;
    }

    internal bool AcceptsRedirect(int slot, in NativeClusterRoute source, ClusterNativeRedirect redirect)
    {
        var hint = redirect.Hint;
        if (redirect.Slot != slot || hint.Epoch < source.Hint.Epoch || !_groups.TryGetValue(hint.GroupId, out var group) || hint.Term < group.Term)
            return false;

        var range = Find(slot);
        if (hint.Epoch != range.Epoch || (!hint.Asking && !string.Equals(range.GroupId, hint.GroupId, StringComparison.Ordinal)))
            return false;

        foreach (var voter in group.Voters)
        {
            if (string.Equals(_nodes[voter].AbsoluteUri, redirect.Address, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    internal NativeClusterTopology WithLeader(in NativeClusterRoute route)
    {
        var group = _groups[route.Hint.GroupId];
        if (group.Term == route.Hint.Term && group.Leader == route.Address)
            return this;

        var groups = new Dictionary<string, Group>(_groups, StringComparer.Ordinal)
        {
            [route.Hint.GroupId] = group with { Leader = route.Address, Term = route.Hint.Term },
        };
        return new NativeClusterTopology(Cluster, Revision, _ranges, groups.ToFrozenDictionary(StringComparer.Ordinal), _nodes, _endpoints, _view);
    }

    internal bool CanReplace(NativeClusterTopology prior)
    {
        if (prior.Cluster != Cluster || Revision < prior.Revision || IsRange != prior.IsRange)
            return false;

        foreach (var (id, group) in prior._groups)
        {
            if (!_groups.TryGetValue(id, out var known))
                continue;

            if ((known.Term != 0 && known.Term < group.Term) ||
                (IsRange && (known.Configuration < group.Configuration ||
                    (known.Configuration == group.Configuration && !known.Voters.SetEquals(group.Voters)) ||
                    (known.Term == group.Term && known.Leader != null && group.Leader != null && known.Leader != group.Leader))))
                return false;
        }

        return (Revision != prior.Revision || HasSameMembers(prior)) &&
            (_view == null ? KeepsSlotOrder(prior) : _view.CanReplace(prior._view!, Revision == prior.Revision));
    }

    internal NativeClusterTopology RetainTermBounds(NativeClusterTopology? prior)
    {
        if (prior == null || prior.Cluster != Cluster || prior.IsRange != IsRange)
            return this;

        Dictionary<string, Group>? groups = null;
        foreach (var (id, group) in _groups)
        {
            if ((!IsRange && group.Leader != null) || !prior._groups.TryGetValue(id, out var previous) || previous.Term <= group.Term)
                continue;

            groups ??= new Dictionary<string, Group>(_groups, StringComparer.Ordinal);
            // A lagging observer of one group must not suppress a newer map or another group's leader.
            // Retain a known endpoint only for exactly the same voter incarnation and configuration.
            Uri? retained = null;
            if (group.Leader != null && previous.Leader != null && group.Configuration == previous.Configuration)
            {
                foreach (var voter in group.Voters)
                {
                    if (_nodes[voter] == previous.Leader && prior._nodes.GetValueOrDefault(voter) == previous.Leader &&
                        _view!.Incarnations[voter] == prior._view!.Incarnations.GetValueOrDefault(voter))
                    {
                        retained = previous.Leader;
                        break;
                    }
                }
            }

            groups[id] = group with { Term = previous.Term, Leader = retained };
        }

        return groups == null
            ? this
            : new NativeClusterTopology(Cluster, Revision, _ranges, groups.ToFrozenDictionary(StringComparer.Ordinal), _nodes, _endpoints, _view);
    }

    private static Dictionary<string, Uri> ReadNodes(List<ClusterTopologyNode> entries)
    {
        var nodes = new Dictionary<string, Uri>(entries.Count, StringComparer.Ordinal);
        var addresses = new HashSet<Uri>();
        foreach (var node in CollectionsMarshal.AsSpan(entries))
        {
            if (node.NodeId.Length == 0 || !Uri.TryCreate(node.NativeAddress, UriKind.Absolute, out var address) ||
                !string.Equals(address.Scheme, Uri.UriSchemeHttps, StringComparison.Ordinal) || address.UserInfo.Length != 0 ||
                address.AbsolutePath.Length != 1 || address.Query.Length != 0 || address.Fragment.Length != 0 ||
                !addresses.Add(address) || !nodes.TryAdd(node.NodeId, address))
                throw InvalidTopology();
        }

        return nodes;
    }

    private static Dictionary<string, Group> ReadGroups(List<ClusterTopologyGroup> entries, Dictionary<string, Uri> nodes)
    {
        var groups = new Dictionary<string, Group>(entries.Count, StringComparer.Ordinal);
        foreach (var group in CollectionsMarshal.AsSpan(entries))
        {
            var voters = ReadVoters(group.Voters, nodes);

            var leader = group.LeaderNodeId;
            var leading = group.LeaderTerm >= 2 && voters.Contains(leader);
            if (!Guid.TryParseExact(group.GroupId, "N", out var id) || id == Guid.Empty || voters.Count < 3 ||
                (!leading && (leader.Length != 0 || group.LeaderTerm != 0)) ||
                !groups.TryAdd(group.GroupId, new Group(leading ? nodes[leader] : null, group.LeaderTerm, voters, group.Configuration)))
                throw InvalidTopology();
        }

        return groups;
    }

    private static HashSet<string> ReadVoters(List<ClusterTopologyVoter> entries, Dictionary<string, Uri> nodes)
    {
        var voters = new HashSet<string>(StringComparer.Ordinal);
        foreach (var voter in CollectionsMarshal.AsSpan(entries))
        {
            if (!nodes.ContainsKey(voter.NodeId) || !voters.Add(voter.NodeId))
                throw InvalidTopology();
        }

        return voters;
    }

    private static SquirixTransportException InvalidTopology() => new(new CallStatus(CacheTransportStatusCode.DataLoss, "Invalid native cluster topology."));

    private bool HasSameMembers(NativeClusterTopology prior)
    {
        if (_nodes.Count != prior._nodes.Count || _groups.Count != prior._groups.Count)
            return false;

        foreach (var (id, address) in prior._nodes)
        {
            if (!_nodes.TryGetValue(id, out var known) || known != address)
                return false;
        }

        foreach (var (id, group) in prior._groups)
        {
            if (!_groups.TryGetValue(id, out var known) || known.Configuration != group.Configuration || !known.Voters.SetEquals(group.Voters))
                return false;
        }

        return true;
    }

    private bool KeepsSlotOrder(NativeClusterTopology prior)
    {
        foreach (var range in _ranges)
            for (var slot = range.FirstSlot; slot < range.EndSlot;)
            {
                var previous = prior.Find(int.CreateChecked(slot));
                if (previous.Epoch > range.Epoch ||
                    (previous.Epoch != range.Epoch && Revision == prior.Revision) ||
                    (previous.Epoch == range.Epoch && !string.Equals(previous.GroupId, range.GroupId, StringComparison.Ordinal)))
                    return false;

                slot = previous.EndSlot;
            }

        return true;
    }

    private ClusterTopologyRange Find(int slot)
    {
        var low = 0;
        var high = _ranges.Length - 1;
        while (low < high)
        {
            var middle = low + ((high - low) / 2);
            if (_ranges[middle].EndSlot <= slot)
                low = middle + 1;
            else
                high = middle;
        }

        return _ranges[low];
    }

    private sealed record Group(Uri? Leader, ulong Term, HashSet<string> Voters, ulong Configuration);
}
