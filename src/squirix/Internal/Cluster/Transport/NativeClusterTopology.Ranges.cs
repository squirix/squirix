using System;
using System.Collections.Frozen;
using System.Collections.Generic;
using System.Runtime.InteropServices;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Internal.Cluster.Transport;

internal sealed partial class NativeClusterTopology
{
    internal string GroupFor(string key) =>
        _view.Select(RangePartitioner.Hash(key)).Group;

    internal NativeClusterRoute? RouteFor(string key)
    {
        var hash = RangePartitioner.Hash(key);
        var (range, id, attempt) = _view.Select(hash);
        var group = _groups[id];
        return group.Leader is { } leader
            ? new NativeClusterRoute(leader, new ClusterDirectHint(id, range.Epoch, group.Term, attempt != Guid.Empty)
            {
                Range = new NativeRangeStamp(Cluster, range.Id, group.Configuration, attempt, hash),
            })
            : null;
    }

    internal bool MayServe(string key, string group) =>
        _view.Matches(RangePartitioner.Hash(key), group, null);

    internal bool CanRemoveAtomically(IReadOnlyList<string> keys)
    {
        if (keys.Count == 0)
            return false;

        var range = _view.Map.Lookup(RangePartitioner.Hash(keys[0]));
        if (_view.Prefixes.ContainsKey(range.Id))
            return false;

        for (var i = 1; i < keys.Count; i++)
        {
            if (_view.Map.Lookup(RangePartitioner.Hash(keys[i])).Id != range.Id)
                return false;
        }

        return true;
    }

    internal bool AcceptsRedirect(string key, in NativeClusterRoute source, ClusterNativeRedirect redirect)
    {
        var hint = redirect.Hint;
        var hash = RangePartitioner.Hash(key);
        var parent = _view.Map.Lookup(hash);
        if (source.Hint.Range is not { } origin || origin.Cluster != Cluster || origin.Hash != hash ||
            hint.Range is not { } stamp || stamp.Cluster != Cluster || stamp.Hash != hash || stamp.RangeId != parent.Id ||
            hint.Epoch != parent.Epoch || hint.Epoch < source.Hint.Epoch || hint.Asking != (stamp.Attempt != Guid.Empty) ||
            !_groups.TryGetValue(hint.GroupId, out var group) || stamp.Configuration != group.Configuration ||
            hint.Term < 2 || hint.Term < group.Term ||
            (hint.Term == group.Term && group.Leader != null && !string.Equals(group.Leader.AbsoluteUri, redirect.Address, StringComparison.Ordinal)) ||
            !_view.Matches(hash, hint.GroupId, stamp.Attempt))
            return false;

        foreach (var voter in group.Voters)
        {
            if (string.Equals(_nodes[voter].AbsoluteUri, redirect.Address, StringComparison.Ordinal))
                return true;
        }

        return false;
    }

    private readonly record struct Prefix(ulong ThroughHash, string Target, Guid Attempt);

    private sealed record RangeView(
        RangeRouteMap Map,
        RangeRoute[] Routes,
        FrozenDictionary<Guid, string> Owners,
        FrozenDictionary<Guid, Prefix[]> Prefixes,
        FrozenSet<Guid> Retired,
        FrozenDictionary<string, Guid> Incarnations)
    {
        internal static RangeView Create(ClusterTopologyResponse response, Guid cluster, Dictionary<string, Group> groups)
        {
            var incarnations = ReadIncarnations(response);

            foreach (var (group, data) in groups)
            {
                if (data.Configuration == 0 || Id(group) == Guid.AllBitsSet)
                    throw InvalidTopology();
            }

            var routes = new RangeRoute[response.Ranges.Count];
            var owners = new Dictionary<Guid, string>();
            for (var i = 0; i < routes.Length; i++)
            {
                var item = response.Ranges[i];
                if (item.FirstSlot != 0 || item.EndSlot != 0 || !groups.ContainsKey(item.GroupId) ||
                    !RangeBoundaryCodec.TryRead(item.Start.Span, false, out var start) ||
                    !RangeBoundaryCodec.TryRead(item.End.Span, i == routes.Length - 1, out var end))
                    throw InvalidTopology();

                var id = Id(item.RangeId);
                if (!owners.TryAdd(id, item.GroupId))
                    throw InvalidTopology();

                routes[i] = new RangeRoute(id, (ulong)start, end, Id(item.GroupId), item.Epoch);
            }

            if (response.MapRevision > response.Revision || !RangeRouteMap.TryCreate(cluster, response.MapRevision, routes, out var map))
                throw InvalidTopology();

            var retired = new HashSet<Guid>();
            foreach (var entry in CollectionsMarshal.AsSpan(response.Retired))
            {
                var id = Id(entry);
                if (owners.ContainsKey(id) || !retired.Add(id))
                    throw InvalidTopology();
            }

            return new RangeView(
                map,
                routes,
                owners.ToFrozenDictionary(),
                ReadPrefixes(response, map, groups, owners),
                retired.ToFrozenSet(),
                incarnations.ToFrozenDictionary(StringComparer.Ordinal));
        }

        internal (RangeRoute Range, string Group, Guid Attempt) Select(ulong hash)
        {
            var range = Map.Lookup(hash);
            if (Prefixes.TryGetValue(range.Id, out var batches))
            {
                var index = FirstCovering(batches, hash);
                if (index < batches.Length)
                    return (range, batches[index].Target, batches[index].Attempt);
            }

            return (range, Owners[range.Id], Guid.Empty);
        }

        /// <summary>Checks all equal hash cuts and their immediate successor because discovery omits tuple suffixes.</summary>
        /// <param name="hash">Key partition hash.</param>
        /// <param name="group">Candidate serving group.</param>
        /// <param name="attempt">Transfer attempt to match, or null to accept any attempt.</param>
        /// <returns>True if the group can serve the key.</returns>
        internal bool Matches(ulong hash, string group, Guid? attempt)
        {
            var range = Map.Lookup(hash);
            if (Prefixes.TryGetValue(range.Id, out var batches))
            {
                for (var i = FirstCovering(batches, hash); i < batches.Length; i++)
                {
                    if (string.Equals(batches[i].Target, group, StringComparison.Ordinal) && (attempt is null || batches[i].Attempt == attempt))
                        return true;

                    if (batches[i].ThroughHash > hash)
                        return false;
                }
            }

            return string.Equals(Owners[range.Id], group, StringComparison.Ordinal) && (attempt is null || attempt == Guid.Empty);
        }

        internal void AddServingGroups(HashSet<string> groups)
        {
            foreach (var owner in Owners.Values)
                _ = groups.Add(owner);

            foreach (var batches in Prefixes.Values)
                _ = groups.Add(batches[0].Target);
        }

        internal bool CanReplace(RangeView prior, bool sameRevision)
        {
            if (sameRevision && !MatchesRevision(prior))
                return false;

            foreach (var (id, previous) in prior.Prefixes)
            {
                if (Retired.Contains(id))
                    continue;

                if (!Prefixes.TryGetValue(id, out var current) || !current.AsSpan().StartsWith(previous) ||
                    (sameRevision && current.Length != previous.Length))
                    return false;
            }

            if (Map.Revision == prior.Map.Revision)
                return Routes.AsSpan().SequenceEqual(prior.Routes) && Retired.SetEquals(prior.Retired);

            if (!Retired.IsSupersetOf(prior.Retired) || Retired.Count == prior.Retired.Count)
                return false;

            foreach (var id in prior.Owners.Keys)
            {
                if (!Owners.ContainsKey(id) && !Retired.Contains(id))
                    return false;
            }

            var before = prior.Map;
            return RangeRouteMap.TryRefresh(ref before, Map.Cluster, Map.Revision, Routes, Retired.Items.AsSpan());
        }

        private static Dictionary<string, Guid> ReadIncarnations(ClusterTopologyResponse response)
        {
            var incarnations = new Dictionary<string, Guid>(StringComparer.Ordinal);
            var unique = new HashSet<Guid>();
            foreach (var node in CollectionsMarshal.AsSpan(response.Nodes))
            {
                var incarnation = Id(node.Incarnation);
                if (!unique.Add(incarnation))
                    throw InvalidTopology();

                incarnations.Add(node.NodeId, incarnation);
            }

            return incarnations;
        }

        private static FrozenDictionary<Guid, Prefix[]> ReadPrefixes(
            ClusterTopologyResponse response,
            RangeRouteMap map,
            Dictionary<string, Group> groups,
            Dictionary<Guid, string> owners)
        {
            var prefixes = new Dictionary<Guid, List<Prefix>>();
            var attempts = new HashSet<Guid>();
            foreach (var item in CollectionsMarshal.AsSpan(response.Overlays))
            {
                var parent = map.Lookup(item.ThroughHash);
                var attempt = Id(item.Attempt);
                if (parent.Id != Id(item.Parent) || !groups.ContainsKey(item.Target) || string.Equals(item.Target, owners[parent.Id], StringComparison.Ordinal) || !attempts.Add(attempt))
                    throw InvalidTopology();

                if (!prefixes.TryGetValue(parent.Id, out var batches))
                {
                    batches = [];
                    prefixes.Add(parent.Id, batches);
                }
                else if (item.ThroughHash < batches[^1].ThroughHash || !string.Equals(item.Target, batches[^1].Target, StringComparison.Ordinal))
                {
                    throw InvalidTopology();
                }

                batches.Add(new Prefix(item.ThroughHash, item.Target, attempt));
            }

            return prefixes.ToFrozenDictionary(static item => item.Key, static item => CopyPrefixes(item.Value));
        }

        private static Prefix[] CopyPrefixes(List<Prefix> prefixes) => [.. prefixes];

        private static Guid Id(string value) =>
            Guid.TryParseExact(value, "N", out var id) && id != Guid.Empty && string.Equals(id.ToString("N"), value, StringComparison.Ordinal) ? id : throw InvalidTopology();

        private static int FirstCovering(Prefix[] batches, ulong hash)
        {
            var low = 0;
            var high = batches.Length;
            while (low < high)
            {
                var middle = low + ((high - low) / 2);
                if (batches[middle].ThroughHash < hash)
                    low = middle + 1;
                else
                    high = middle;
            }

            return low;
        }

        private bool MatchesRevision(RangeView prior)
        {
            if (Prefixes.Count != prior.Prefixes.Count || Map.Revision != prior.Map.Revision)
                return false;

            foreach (var (node, incarnation) in prior.Incarnations)
            {
                if (Incarnations.GetValueOrDefault(node) != incarnation)
                    return false;
            }

            return true;
        }
    }
}
