using System;
using System.Collections.Generic;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Transport.Wire;

namespace Squirix.Server.TestKit.Networking;

/// <summary>Finds a key for the physical serving node by reading its public versioned native topology.</summary>
internal static class DynamicTopologyProbe
{
    internal static async Task<string> DescribeAsync(Uri endpoint, string key, CancellationToken token)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        var view = await new CacheWireClient(channel).ReadTopologyAsync(1, token).ConfigureAwait(false);
        var slot = RedisHashSlot.GetSlot(key);
        var placement = FindOwnership(view, slot, 0);
        var leader = placement is { } owner ? FindLeader(view, owner.GroupId) : null;
        var report = new StringBuilder();
        _ = report.AppendLine(
            CultureInfo.InvariantCulture,
            $"Topology revision {view.Revision}, nodes {view.Nodes.Count}, ranges {view.Ranges.Count}. Slot {slot}, owner {placement?.GroupId}, epoch {placement?.Epoch}, leader {leader?.Endpoint}, term {leader?.Term}.");
        foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
        {
            _ = report.Append(CultureInfo.InvariantCulture, $"Group {group.GroupId}, leader {group.LeaderNodeId}, term {group.LeaderTerm}, voters:");
            foreach (var voter in CollectionsMarshal.AsSpan(group.Voters))
                _ = report.Append(' ').Append(voter.NodeId);

            _ = report.AppendLine();
        }

        return report.ToString();
    }

    internal static async Task<Dictionary<string, string>> ReadGroupKeysAsync(Uri endpoint, int count, CancellationToken token, string? credential = null)
    {
        using var channel = new PublicBinaryChannel(endpoint, credential);
        var client = new CacheWireClient(channel);
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(25), TimeProvider.System, token);
        while (true)
        {
            var view = await ReadViewAsync(client, deadline.Token).ConfigureAwait(false);
            if (view != null && AllGroupsServe(view, count))
            {
                var keys = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
                {
                    if (FindKey(view, group.GroupId) is { } key)
                        keys.Add(group.GroupId, key);
                }

                if (keys.Count == count)
                    return keys;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
        }
    }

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

    internal static async Task<(Uri Observer, (string GroupId, ulong Epoch, string[] Voters) Ownership)> ObserveCutoverAsync(
        Uri joined, Uri seed, string key, ulong minimumEpoch, CancellationToken token)
    {
        using var joinedChannel = new PublicBinaryChannel(joined);
        using var seedChannel = new PublicBinaryChannel(seed);
        var joinedClient = new CacheWireClient(joinedChannel);
        var seedClient = new CacheWireClient(seedChannel);
        var slot = RedisHashSlot.GetSlot(key);
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(50), TimeProvider.System, token);
        ulong joinedRevision = 0;
        ulong seedRevision = 0;
        var unavailableRounds = 0;
        try
        {
            while (true)
            {
                // Topology discovery may perform a one-second status round for each of the six RF5 groups.
                var end = TimeProvider.System.GetUtcNow().UtcDateTime.AddSeconds(8);
                var joinedRead = ReadViewAsync(joinedClient, deadline.Token, end);
                var seedRead = ReadViewAsync(seedClient, deadline.Token, end);
                var views = await Task.WhenAll(joinedRead, seedRead).ConfigureAwait(false);
                joinedRevision = views[0]?.Revision ?? joinedRevision;
                seedRevision = views[1]?.Revision ?? seedRevision;
                if (views[0] == null && views[1] == null)
                    unavailableRounds++;

                if (views[0] is { } joinedView && FindOwnership(joinedView, slot, minimumEpoch) is { } joinedOwnership)
                    return (joined, joinedOwnership);
                if (views[1] is { } seedView && FindOwnership(seedView, slot, minimumEpoch) is { } seedOwnership)
                    return (seed, seedOwnership);

                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException error) when (deadline.IsCancellationRequested && !token.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Slot {slot} did not reach ownership epoch {minimumEpoch}. Last catalog revisions: joined {joinedRevision}, seed {seedRevision}. Polls without topology from either node: {unavailableRounds}.", error);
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

    internal static async Task<(Uri Endpoint, ulong Term)> FindLeaderAsync(
        Uri endpoint, string key, ulong minimumEpoch, Uri? excluded, CancellationToken token, ulong afterTerm = 0)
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
                FindLeader(view, owned.GroupId) is { } leader && leader.Endpoint != excluded && leader.Term > afterTerm)
                return leader;

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
        }
    }

    internal static async Task<(ulong Revision, int SlotsPerGroup, int MovedSlots, int RangeCount, JsonObject Voters)> WaitForBalancedSlotCountsAsync(
        Uri endpoint, int replicas, TimeSpan bound, CancellationToken token)
    {
        var view = await Balance.WaitAsync((endpoint, replicas, 0), bound, TimeProvider.System, Balance.ReadSettledAsync, token).ConfigureAwait(false);
        var (smallest, _, moved) = CountSlots(view);
        return (view.Revision, smallest, moved, view.Ranges.Count, VerifyVoters(view, replicas));
    }

    internal static async Task<JsonObject> ReadBalancedAuthorityAsync(Uri endpoint, int replicas, ulong minimumRevision, CancellationToken token)
    {
        var view = await Balance.WaitAsync((endpoint, replicas, minimumRevision), TimeSpan.FromSeconds(50), TimeProvider.System, Balance.ReadSettledAsync, token).ConfigureAwait(false);
        VerifyBalancedPlacement(view, replicas);

        var voters = VerifyVoters(view, replicas);
        var ownership = new JsonArray();
        var groups = new JsonObject();
        var servingVoters = new HashSet<string>(StringComparer.Ordinal);
        foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
        {
            var leaderIsVoter = false;
            foreach (var voter in CollectionsMarshal.AsSpan(group.Voters))
            {
                leaderIsVoter |= string.Equals(voter.NodeId, group.LeaderNodeId, StringComparison.Ordinal);
                _ = servingVoters.Add(voter.NodeId);
            }

            if (!leaderIsVoter)
                throw new InvalidOperationException($"Group {group.GroupId} advertises a leader outside its voters.");

            var count = 0;
            foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
            {
                if (string.Equals(range.GroupId, group.GroupId, StringComparison.Ordinal))
                    count += int.CreateChecked(range.EndSlot - range.FirstSlot);
            }

            groups.Add(group.GroupId, new JsonObject
            {
                ["slots"] = count,
                ["leader"] = group.LeaderNodeId,
                ["term"] = group.LeaderTerm,
            });
        }

        if (servingVoters.Count != replicas + 1)
            throw new InvalidOperationException("The admitted process does not participate in the serving replica groups.");

        foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
        {
            JsonNode entry = new JsonObject
            {
                ["first"] = range.FirstSlot,
                ["end"] = range.EndSlot,
                ["group"] = range.GroupId,
                ["epoch"] = range.Epoch,
            };
            ownership.Add(entry);
        }

        return new JsonObject
        {
            ["revision"] = view.Revision,
            ["ownership"] = ownership,
            ["groups"] = groups,
            ["voters"] = voters,
        };
    }

    private static void VerifyBalancedPlacement(ClusterTopologyResponse view, int replicas)
    {
        var (smallest, largest, moved) = CountSlots(view);
        var expected = RedisHashSlot.Count / (replicas + 1);
        if (view.Nodes.Count != replicas + 1 || !AllGroupsServe(view, replicas + 1) || smallest != expected || largest - smallest > 1 || moved < expected || moved > expected + 1)
            throw new InvalidOperationException("The complete slot map is not balanced with serving authority in every group.");
    }

    private static JsonObject VerifyVoters(ClusterTopologyResponse view, int replicas)
    {
        var membership = new JsonObject();
        foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
        {
            var distinct = new HashSet<string>(StringComparer.Ordinal);
            var names = new JsonArray();
            foreach (var voter in CollectionsMarshal.AsSpan(group.Voters))
            {
                if (string.IsNullOrEmpty(voter.NodeId) || FindNode(view, voter.NodeId) == null || !distinct.Add(voter.NodeId))
                    throw new InvalidOperationException($"Group {group.GroupId} has an unknown or duplicate voter.");

                JsonNode? name = JsonValue.Create(voter.NodeId);
                names.Add(name);
            }

            if (distinct.Count != replicas)
                throw new InvalidOperationException($"Group {group.GroupId} has {distinct.Count} voters after expansion, expected {replicas}.");

            membership.Add(group.GroupId, names);
        }

        return membership;
    }

    private static (int Smallest, int Largest, int Moved) CountSlots(ClusterTopologyResponse view)
    {
        var totals = new Dictionary<string, int>(view.Groups.Count, StringComparer.Ordinal);
        foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
            totals.Add(group.GroupId, 0);

        var covered = 0;
        var moved = 0;
        foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
        {
            if (range.FirstSlot != covered || range.EndSlot <= range.FirstSlot || range.EndSlot > RedisHashSlot.Count || range.Epoch is 0 or > 2)
                throw new InvalidOperationException("The first expansion requires complete contiguous slots and at most one move per slot.");

            var count = int.CreateChecked(range.EndSlot - range.FirstSlot);
            totals[range.GroupId] += count;
            moved += range.Epoch == 2 ? count : 0;
            covered = int.CreateChecked(range.EndSlot);
        }

        if (covered != RedisHashSlot.Count)
            throw new InvalidOperationException("The published topology did not cover every slot.");

        var smallest = int.MaxValue;
        var largest = 0;
        foreach (var slots in totals.Values)
        {
            smallest = Math.Min(smallest, slots);
            largest = Math.Max(largest, slots);
        }

        return (smallest, largest, moved);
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

    private static async Task<ClusterTopologyResponse?> ReadViewAsync(CacheWireClient client, CancellationToken token, DateTime? deadline = null)
    {
        try
        {
            return await client.ReadTopologyAsync(1, token, deadline).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode == FrameStatus.Cancelled && token.IsCancellationRequested)
        {
            throw new OperationCanceledException(error.Message, error, token);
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

    internal static class Diagnostics
    {
        internal static async Task<string> ReadObservationAsync(Uri observer, string key, CancellationToken token)
        {
            try
            {
                return await DynamicTopologyProbe.DescribeAsync(observer, key, token).ConfigureAwait(false);
            }
            catch (Exception error) when (error is ServerCallException or OperationCanceledException)
            {
                return $"Topology unavailable for {key}: {error.Message}";
            }
        }
    }

    internal static class Balance
    {
        internal static async Task<ClusterTopologyResponse?> ReadSettledAsync(Uri endpoint, DateTime end, CancellationToken token)
        {
            var view = await ReadAsync(endpoint, end, token).ConfigureAwait(false);
            if (view == null || !Balanced(view, view.Nodes.Count, out _))
                return view;

            // The metadata leader fences this exact revision with a quorum and refuses it while transfer claims remain.
            var request = new ClusterScanRequest { CacheName = "dynamic-balance", ClusterId = view.ClusterId, Revision = view.Revision };
            for (var index = 0; index < view.Nodes.Count; index++)
            {
                token.ThrowIfCancellationRequested();
                if (await ConfirmsRevisionAsync(new Uri(view.Nodes[index].NativeAddress), request, end, token).ConfigureAwait(false))
                    return view;
            }

            return null;
        }

        internal static async Task<ClusterTopologyResponse?> ReadAsync(Uri endpoint, DateTime end, CancellationToken token)
        {
            // Dispose even a timed-out session before opening another connection to this same process.
            using var channel = new PublicBinaryChannel(endpoint);
            return await new CacheWireClient(channel).ReadTopologyAsync(1, token, end).ConfigureAwait(false);
        }

        internal static async Task<ClusterTopologyResponse> WaitAsync(
            (Uri Endpoint, int Replicas, ulong MinimumRevision) target,
            TimeSpan bound,
            TimeProvider clock,
            Func<Uri, DateTime, CancellationToken, Task<ClusterTopologyResponse?>> read,
            CancellationToken token)
        {
            using var deadline = new TimedCancellation(bound, clock, token);
            var lastReport = clock.GetTimestamp();
            var lastMove = lastReport;
            var completed = 0;
            var attempts = 0;
            ClusterTopologyResponse? last = null;
            ServerCallException? lastFailure = null;
            try
            {
                while (true)
                {
                    deadline.Token.ThrowIfCancellationRequested();
                    attempts++;

                    // Discovery can consult six groups in sequence, each with a one-second peer status budget.
                    var end = clock.GetUtcNow().UtcDateTime.AddSeconds(8);
                    var (view, failure) = await ReadAttemptAsync(read, target.Endpoint, end, deadline.Token).ConfigureAwait(false);
                    lastFailure = failure;
                    deadline.Token.ThrowIfCancellationRequested();
                    last = view ?? last;
                    if (Balanced(view, target.Replicas + 1, out var moved) && view is { } balanced && balanced.Revision >= target.MinimumRevision)
                        return balanced;

                    if (moved > completed)
                    {
                        completed = moved;
                        lastMove = clock.GetTimestamp();
                    }

                    if (clock.GetElapsedTime(lastReport) >= TimeSpan.FromSeconds(20))
                    {
                        await Console.Out.WriteLineAsync(Describe(target, attempts, last, lastFailure).AsMemory(), token).ConfigureAwait(false);
                        lastReport = clock.GetTimestamp();
                    }

                    if (clock.GetElapsedTime(lastMove) >= TimeSpan.FromMinutes(5))
                        throw new TimeoutException($"RF{target.Replicas} expansion stopped advancing after {completed} slot moves.");

                    await Task.Delay(TimeSpan.FromSeconds(1), clock, deadline.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException error) when (deadline.IsCancellationRequested && !token.IsCancellationRequested)
            {
                throw new TimeoutException($"Balance did not converge within {bound}. {Describe(target, attempts, last, lastFailure)}", error);
            }
        }

        private static async Task<bool> ConfirmsRevisionAsync(Uri endpoint, ClusterScanRequest request, DateTime end, CancellationToken token)
        {
            try
            {
                using var channel = new PublicBinaryChannel(endpoint);
                var fence = await channel.ExchangeAsync(BinaryOperation.ClusterScan, request, ClusterScanResponse.Parser, end, token).ConfigureAwait(false);
                return fence.Revision == request.Revision;
            }
            catch (ServerCallException error) when (error.StatusCode is FrameStatus.Aborted or FrameStatus.FailedPrecondition or FrameStatus.Unavailable or FrameStatus.DeadlineExceeded)
            {
                return false;
            }
        }

        private static async Task<(ClusterTopologyResponse? View, ServerCallException? Failure)> ReadAttemptAsync(
            Func<Uri, DateTime, CancellationToken, Task<ClusterTopologyResponse?>> read, Uri endpoint, DateTime end, CancellationToken token)
        {
            try
            {
                return (await read(endpoint, end, token).ConfigureAwait(false), null);
            }
            catch (ServerCallException error) when (error.StatusCode == FrameStatus.Cancelled && token.IsCancellationRequested)
            {
                throw new OperationCanceledException(error.Message, error, token);
            }
            catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.DeadlineExceeded)
            {
                return (null, error);
            }
        }

        private static bool Balanced(ClusterTopologyResponse? view, int groups, out int moved)
        {
            moved = 0;
            if (view?.Groups.Count != groups)
                return false;

            var (smallest, largest, transferred) = CountSlots(view);
            moved = transferred;
            return largest - smallest <= 1 && moved > 0 && AllGroupsServe(view, groups) && MatchesPlannedCounts(view, groups);
        }

        private static bool MatchesPlannedCounts(ClusterTopologyResponse view, int groups)
        {
            // Group ids are canonical N-format GUIDs. Ordinal order matches the planner's Guid order.
            var counts = new SortedDictionary<string, int>(StringComparer.Ordinal);
            foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
            {
                if (!counts.TryAdd(group.GroupId, 0))
                    return false;
            }

            foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
            {
                if (!counts.TryGetValue(range.GroupId, out var count))
                    return false;

                counts[range.GroupId] = count + int.CreateChecked(range.EndSlot - range.FirstSlot);
            }

            var (share, remainder) = Math.DivRem(RedisHashSlot.Count, groups);
            foreach (var count in counts.Values)
            {
                if (count != share + (remainder-- > 0 ? 1 : 0))
                    return false;
            }

            return true;
        }

        private static string Describe((Uri Endpoint, int Replicas, ulong MinimumRevision) target, int attempts, ClusterTopologyResponse? view, ServerCallException? failure)
        {
            var report = new StringBuilder();
            if (failure != null)
                _ = report.Append(CultureInfo.InvariantCulture, $"Last topology RPC failed with {failure.StatusCode}: {failure.Message}. ");
            if (view == null)
                return report.Append(CultureInfo.InvariantCulture, $"RF{target.Replicas} endpoint {target.Endpoint}, attempts {attempts}, no topology received.").ToString();

            if (view.Groups.Count == target.Replicas + 1)
            {
                var (smallest, largest, moved) = CountSlots(view);
                _ = report.Append(CultureInfo.InvariantCulture, $"Slot balance progress: revision {view.Revision}, smallest {smallest}, largest {largest}, moved {moved}. ");
                foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
                {
                    if (group.LeaderTerm < 2 || FindNode(view, group.LeaderNodeId) == null)
                        _ = report.Append(CultureInfo.InvariantCulture, $"Waiting for leader of {group.GroupId} (term {group.LeaderTerm}). ");
                }
            }

            return report.Append(CultureInfo.InvariantCulture, $"RF{target.Replicas} endpoint {target.Endpoint}, attempts {attempts}, groups {view.Groups.Count}, minimum revision {target.MinimumRevision}.").ToString();
        }
    }
}
