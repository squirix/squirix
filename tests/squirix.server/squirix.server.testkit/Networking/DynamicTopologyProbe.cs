using System;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Transport.Binary;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Cache;

namespace Squirix.Server.TestKit.Networking;

/// <summary>Finds a key for the physical serving node by reading its public versioned native topology.</summary>
internal static class DynamicTopologyProbe
{
    internal static async Task<(string Key, Uri Leader)> FindRouteAsync(Uri endpoint, int replicaCount, CancellationToken token)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        var client = new CacheWireClient(channel);
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(20), TimeProvider.System, token);
        while (true)
        {
            deadline.Token.ThrowIfCancellationRequested();
            var route = await ReadRouteAsync(client, replicaCount, deadline.Token).ConfigureAwait(false);
            if (route is { } ready)
                return ready;

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
        }
    }

    internal static async Task<(string GroupId, ulong Epoch, string[] Voters)> ReadOwnershipAsync(
        Uri endpoint, string key, ulong minimumEpoch, CancellationToken token)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        var client = new CacheWireClient(channel);
        var slot = RedisHashSlot.GetSlot(key);
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(50), TimeProvider.System, token);
        while (true)
        {
            deadline.Token.ThrowIfCancellationRequested();
            var view = await ReadViewAsync(client, deadline.Token).ConfigureAwait(false);
            if (view != null && FindOwnership(view, slot, minimumEpoch) is { } owned)
                return owned;

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
        }
    }

    internal static async Task WaitForServingGroupsAsync(Uri endpoint, int expectedGroups, CancellationToken token)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        var client = new CacheWireClient(channel);
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(35), TimeProvider.System, token);
        while (true)
        {
            deadline.Token.ThrowIfCancellationRequested();
            var view = await ReadViewAsync(client, deadline.Token).ConfigureAwait(false);
            if (view != null && AllGroupsServe(view, expectedGroups))
                return;

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
        }
    }

    internal static async Task<Uri> FindServingNodeAsync(Uri endpoint, string key, ulong minimumEpoch, Uri? excluded, CancellationToken token) =>
        (await FindLeaderAsync(endpoint, key, minimumEpoch, excluded, token).ConfigureAwait(false)).Endpoint;

    internal static async Task<(Uri Endpoint, ulong Term)> FindLeaderAsync(Uri endpoint, string key, ulong minimumEpoch, Uri? excluded, CancellationToken token)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        var client = new CacheWireClient(channel);
        var slot = RedisHashSlot.GetSlot(key);
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(30), TimeProvider.System, token);
        while (true)
        {
            deadline.Token.ThrowIfCancellationRequested();
            var view = await ReadViewAsync(client, deadline.Token).ConfigureAwait(false);
            if (view != null && FindOwnership(view, slot, minimumEpoch) is { } owned &&
                FindLeader(view, owned.GroupId) is { } leader && leader.Endpoint != excluded)
                return leader;

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
        }
    }

    private static bool AllGroupsServe(ClusterTopologyResponse view, int expectedGroups)
    {
        if (view.Groups.Count != expectedGroups)
            return false;

        foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
        {
            if (group.LeaderTerm < 2 || FindNode(view, group.LeaderNodeId) == null)
                return false;
        }

        return true;
    }

    private static (Uri Endpoint, ulong Term)? FindLeader(ClusterTopologyResponse view, string groupId)
    {
        foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
        {
            if (group.LeaderTerm != 0 && string.Equals(group.GroupId, groupId, StringComparison.Ordinal) && FindNode(view, group.LeaderNodeId) is { } endpoint)
                return (endpoint, group.LeaderTerm);
        }

        return null;
    }

    private static (string GroupId, ulong Epoch, string[] Voters)? FindOwnership(ClusterTopologyResponse view, int slot, ulong minimumEpoch)
    {
        foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
        {
            if (slot < range.FirstSlot || slot >= range.EndSlot || range.Epoch < minimumEpoch)
                continue;

            foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
            {
                if (!string.Equals(group.GroupId, range.GroupId, StringComparison.Ordinal))
                    continue;

                var voters = new string[group.Voters.Count];
                for (var i = 0; i < voters.Length; i++)
                    voters[i] = group.Voters[i].NodeId;

                return (range.GroupId, range.Epoch, voters);
            }
        }

        return null;
    }

    private static async Task<ClusterTopologyResponse?> ReadViewAsync(CacheWireClient client, CancellationToken token)
    {
        try
        {
            return await client.ReadTopologyAsync(1, token).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded)
        {
            return null;
        }
    }

    private static async Task<(string Key, Uri Leader)?> ReadRouteAsync(CacheWireClient client, int replicaCount, CancellationToken token)
    {
        var view = await ReadViewAsync(client, token).ConfigureAwait(false);
        if (view == null)
            return null;

        foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
        {
            if (group.Voters.Count != replicaCount)
                throw new InvalidOperationException("The data group does not have the requested replication width.");
            if (group.LeaderTerm >= 2 && FindNode(view, group.LeaderNodeId) is { } leader && FindKey(view, group.GroupId) is { } key)
                return (key, leader);
        }

        return null;
    }

    private static Uri? FindNode(ClusterTopologyResponse view, string nodeId)
    {
        foreach (var node in CollectionsMarshal.AsSpan(view.Nodes))
        {
            if (string.Equals(node.NodeId, nodeId, StringComparison.Ordinal))
                return new Uri(node.NativeAddress);
        }

        return null;
    }

    private static string? FindKey(ClusterTopologyResponse view, string groupId)
    {
        foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
        {
            if (!string.Equals(range.GroupId, groupId, StringComparison.Ordinal))
                continue;

            for (var index = 0; index < RedisHashSlot.Count; index++)
            {
                var key = string.Create(CultureInfo.InvariantCulture, $"process{index}");
                var slot = RedisHashSlot.GetSlot(key);
                if (slot >= range.FirstSlot && slot < range.EndSlot)
                    return key;
            }
        }

        return null;
    }
}
