using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.TestKit.Diagnostics;
using Squirix.Transport.Wire;
using Squirix.Transport.Wire.Primitives;

namespace Squirix.Server.TestKit.Networking;

/// <summary>Finds a key for the physical serving node by reading its public versioned native topology.</summary>
internal static class DynamicTopologyProbe
{
    private static readonly TimeSpan OwnershipPollInterval = TimeSpan.FromMilliseconds(100);
    private static readonly TimeSpan OwnershipTimeout = TimeSpan.FromSeconds(50);

    internal static async Task<string> DescribeAsync(Uri endpoint, string key, CancellationToken token)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        var view = await new CacheWireClient(channel).ReadTopologyAsync(2, token).ConfigureAwait(false);
        return new Diagnostics.Observation(view, null).DescribeKey(key);
    }

    internal static async Task<(Uri Endpoint, ulong Term)> FindLeaderAsync(
        Uri endpoint,
        string key,
        ulong minimumEpoch,
        Uri? excluded,
        CancellationToken token,
        ulong afterTerm = 0)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        var client = new CacheWireClient(channel);
        var hash = RangePartitioner.Hash(key);
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(30), TimeProvider.System, token);
        while (true)
        {
            deadline.Token.ThrowIfCancellationRequested();
            var view = await ReadViewAsync(client, deadline.Token).ConfigureAwait(false);
            if (view != null && FindOwnership(view, hash, minimumEpoch) is { } owned && FindLeader(view, owned.GroupId) is { } leader && leader.Endpoint != excluded &&
                leader.Term > afterTerm)
                return leader;

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
        }
    }

    internal static string? FindRangeKey(string prefix, UInt128 start, UInt128 end)
    {
        for (var index = 0; index < 16_384; index++)
        {
            var key = string.Create(CultureInfo.InvariantCulture, $"{prefix}{index}");
            var hash = RangePartitioner.Hash(key);
            if (hash >= start && hash < end)
                return key;
        }

        return null;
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

    internal static async Task<Uri> FindServingNodeAsync(Uri endpoint, string key, ulong minimumEpoch, Uri? excluded, CancellationToken token) =>
        (await FindLeaderAsync(endpoint, key, minimumEpoch, excluded, token).ConfigureAwait(false)).Endpoint;

    internal static UInt128 MovedHashes(InitialMap initial, ClusterTopologyResponse view, bool final)
    {
        if (!string.Equals(initial.Cluster, view.ClusterId, StringComparison.Ordinal))
            throw new InvalidOperationException("Expansion changed the cluster identity.");

        var founders = new HashSet<string>(StringComparer.Ordinal);
        foreach (var range in initial.Ownership)
            _ = founders.Add(range.Group);

        UInt128 moved = 0;
        foreach (var current in Coverage.ReadCoverage(view))
            foreach (var old in initial.Ownership)
            {
                var start = UInt128.Max(current.Start, old.Start);
                var end = UInt128.Min(current.End, old.End);
                if (start >= end)
                    continue;

                var changed = !string.Equals(old.Group, current.Group, StringComparison.Ordinal);
                if (changed)
                    moved += end - start;

                if (final)
                    Coverage.ValidateLineage(in current, in old, changed, founders);
            }

        return moved;
    }

    internal static async Task<(Uri Observer, (string GroupId, ulong Epoch, string[] Voters) Ownership)> ObserveCutoverAsync(
        Uri joined,
        Uri seed,
        string key,
        ulong minimumEpoch,
        CancellationToken token)
    {
        using var joinedChannel = new PublicBinaryChannel(joined);
        using var seedChannel = new PublicBinaryChannel(seed);
        var joinedClient = new CacheWireClient(joinedChannel);
        var seedClient = new CacheWireClient(seedChannel);
        var hash = RangePartitioner.Hash(key);
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(50), TimeProvider.System, token);
        var started = Stopwatch.GetTimestamp();
        var joinedTrace = new CutoverTrace();
        var seedTrace = new CutoverTrace();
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
                joinedTrace.Observe(views[0], hash, started);
                seedTrace.Observe(views[1], hash, started);
                if (views[0] == null && views[1] == null)
                    unavailableRounds++;

                if (views[0] is { } joinedView && FindOwnership(joinedView, hash, minimumEpoch) is { } joinedOwnership)
                    return (joined, joinedOwnership);
                if (views[1] is { } seedView && FindOwnership(seedView, hash, minimumEpoch) is { } seedOwnership)
                    return (seed, seedOwnership);

                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException error) when (deadline.IsCancellationRequested && !token.IsCancellationRequested)
        {
            throw new TimeoutException(
                $"Hash {hash} did not reach ownership epoch {minimumEpoch}. Last catalog revisions: joined {joinedTrace.Revision}, seed {seedTrace.Revision}. Polls without topology from either node: {unavailableRounds}. " +
                $"Started={started} frequency={Stopwatch.Frequency} joined={joinedTrace} seed={seedTrace}",
                error);
        }
    }

    internal static async Task<JsonObject> ReadBalancedAuthorityAsync(Uri endpoint, InitialMap initial, ulong minimumRevision, CancellationToken token)
    {
        var replicas = initial.Ownership.Length;
        var view = await Balance.WaitAsync((endpoint, replicas, minimumRevision), TimeSpan.FromSeconds(50), TimeProvider.System, Balance.ReadSettledAsync, token, initial)
                                .ConfigureAwait(false);
        if (view.Nodes.Count != replicas + 1)
            throw new InvalidOperationException("Unexpected number of members after expansion.");
        var moved = MovedHashes(initial, view, true);

        var voters = Coverage.VerifyVoters(view, replicas);
        var ownership = new JsonArray();
        var (groups, configurations) = Coverage.GroupDetails(view, replicas);

        foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
        {
            JsonNode entry = new JsonObject
            {
                ["first"] = Coverage.Boundary(range.Start).ToString(CultureInfo.InvariantCulture),
                ["end"] = Coverage.Upper(view, range).ToString(CultureInfo.InvariantCulture),
                ["id"] = range.RangeId,
                ["group"] = range.GroupId,
                ["epoch"] = range.Epoch,
            };
            ownership.Add(entry);
        }

        return new JsonObject
        {
            ["revision"] = view.Revision,
            ["clusterId"] = view.ClusterId,
            ["mapRevision"] = view.MapRevision,
            ["movedHashes"] = moved.ToString(CultureInfo.InvariantCulture),
            ["ownership"] = ownership,
            ["groups"] = groups,
            ["configurations"] = configurations,
            ["voters"] = voters,
        };
    }

    internal static async Task<Dictionary<string, string>> ReadGroupKeysAsync(
        Uri endpoint,
        int count,
        CancellationToken token,
        string? credential = null,
        string prefix = "process")
    {
        using var channel = new PublicBinaryChannel(endpoint, credential);
        var client = new CacheWireClient(channel);
        using var deadline = new TimedCancellation(TimeSpan.FromSeconds(25), TimeProvider.System, token);
        while (true)
        {
            var view = await ReadViewAsync(client, deadline.Token).ConfigureAwait(false);
            if (view != null && Coverage.AllGroupsServe(view, count))
            {
                var keys = new Dictionary<string, string>(StringComparer.Ordinal);
                foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
                {
                    if (FindKey(view, group.GroupId, prefix) is { } key)
                        keys.Add(group.GroupId, key);
                }

                if (keys.Count == count)
                    return keys;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
        }
    }

    internal static async Task<InitialMap> ReadInitialMapAsync(Uri endpoint, int replicas, CancellationToken token, string? credential = null)
    {
        await WaitForServingGroupsAsync(endpoint, replicas, token, credential).ConfigureAwait(false);
        using var channel = new PublicBinaryChannel(endpoint, credential);
        var view = await new CacheWireClient(channel).ReadTopologyAsync(2, token).ConfigureAwait(false);
        var ownership = Coverage.ReadCoverage(view);
        _ = Coverage.CountHashes(view);
        if (view.Groups.Count != replicas || ownership.Length != replicas || view.Overlays.Count != 0 || view.Nodes.Count != replicas || !Coverage.AllGroupsServe(view, replicas))
            throw new InvalidOperationException("The initial map is not a settled founder deployment.");

        _ = Coverage.VerifyVoters(view, replicas);
        var founders = new HashSet<string>(StringComparer.Ordinal);
        foreach (var range in ownership)
        {
            if (range.Epoch != 1 || !founders.Add(range.Group))
                throw new InvalidOperationException("Expected one founding range per group.");
        }

        return new InitialMap(view.ClusterId, view.Revision, ownership);
    }

    internal static async Task<ClusterDirectHint?> ReadLeaderHintAsync(
        CacheWireClient client,
        Uri endpoint,
        (string Group, ulong Epoch) placement,
        string key,
        CancellationToken token)
    {
        var view = await ReadViewAsync(client, token).ConfigureAwait(false);
        if (view == null || view.Overlays.Count != 0 || FindLeader(view, placement.Group) is not { } leader || leader.Endpoint != endpoint)
            return null;

        var hash = RangePartitioner.Hash(key);
        foreach (var range in Coverage.ReadCoverage(view))
        {
            if (hash < range.Start || hash >= range.End || !string.Equals(range.Group, placement.Group, StringComparison.Ordinal) || range.Epoch != placement.Epoch)
                continue;
            foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
            {
                if (string.Equals(group.GroupId, range.Group, StringComparison.Ordinal) && group.Configuration > 0)
                {
                    return new ClusterDirectHint(range.Group, range.Epoch, leader.Term)
                    {
                        Range = new NativeRangeStamp(Guid.ParseExact(view.ClusterId, "N"), Guid.ParseExact(range.Id, "N"), group.Configuration, Guid.Empty, hash),
                    };
                }
            }
        }

        return null;
    }

    internal static async Task<(string GroupId, ulong Epoch, string[] Voters)> ReadOwnershipAsync(
        Uri endpoint,
        string key,
        ulong minimumEpoch,
        CancellationToken token,
        Action<string>? progress = null)
    {
        using var channel = new PublicBinaryChannel(endpoint);
        var client = new CacheWireClient(channel);
        var hash = RangePartitioner.Hash(key);
        using var deadline = new TimedCancellation(OwnershipTimeout, TimeProvider.System, token);
        var started = Stopwatch.GetTimestamp();
        var lastChange = started;
        ulong? revision = null;
        var polls = 0;
        var unavailable = 0;
        var completed = 0;
        var readStarted = started;
        var longestReadMs = 0d;
        try
        {
            while (true)
            {
                deadline.Token.ThrowIfCancellationRequested();
                polls++;
                readStarted = Stopwatch.GetTimestamp();
                var view = await ReadViewAsync(client, deadline.Token).ConfigureAwait(false);
                longestReadMs = Math.Max(longestReadMs, Stopwatch.GetElapsedTime(readStarted).TotalMilliseconds);
                completed++;
                if (view == null)
                {
                    unavailable++;
                }
                else
                {
                    if (progress != null && revision != view.Revision)
                    {
                        var route = FindOwnership(view, hash, 0);
                        lastChange = Stopwatch.GetTimestamp();
                        revision = view.Revision;
                        progress(
                            $"ownership elapsedMs={Stopwatch.GetElapsedTime(started, lastChange).TotalMilliseconds:F0} revision={revision} ranges={view.Ranges.Count} owner={route?.GroupId} epoch={route?.Epoch} expected={minimumEpoch}");
                    }

                    if (FindOwnership(view, hash, minimumEpoch) is { } owned)
                        return owned;
                }

                await Task.Delay(OwnershipPollInterval, TimeProvider.System, deadline.Token).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException)
        {
            progress?.Invoke(
                $"ownership cancelled revision={revision} expected={minimumEpoch} polls={polls} unavailable={unavailable} reading={polls > completed} " +
                $"maxReadMs={longestReadMs:F0} pendingReadMs={(polls > completed ? Stopwatch.GetElapsedTime(readStarted).TotalMilliseconds : 0):F0} " +
                $"unchangedMs={Stopwatch.GetElapsedTime(lastChange).TotalMilliseconds:F0} callerCancelled={token.IsCancellationRequested}");
            throw;
        }
    }

    internal static async Task<(ulong Revision, ulong HashesPerGroup, ulong MovedHashes, int RangeCount, JsonObject Voters)> WaitForBalancedRangesAsync(
        Uri endpoint,
        InitialMap initial,
        TimeSpan bound,
        CancellationToken token)
    {
        var replicas = initial.Ownership.Length;
        var view = await Balance.WaitAsync((endpoint, replicas, initial.Revision + 1), bound, TimeProvider.System, Balance.ReadSettledAsync, token, initial).ConfigureAwait(false);
        var (smallest, _, _) = Coverage.CountHashes(view);
        var moved = MovedHashes(initial, view, true);
        return (view.Revision, ulong.CreateChecked(smallest), checked((ulong)moved), view.Ranges.Count, Coverage.VerifyVoters(view, replicas));
    }

    internal static Task WaitForServingGroupsAsync(Uri endpoint, int expectedGroups, CancellationToken token, string? credential = null) =>
        Routing.ReadServingGroupsAsync(endpoint, expectedGroups, credential, token);

    private static string? FindKey(ClusterTopologyResponse view, string groupId, string prefix = "process")
    {
        foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
        {
            if (!string.Equals(range.GroupId, groupId, StringComparison.Ordinal))
                continue;

            if (FindRangeKey(prefix, Coverage.Boundary(range.Start), Coverage.Upper(view, range)) is { } key)
                return key;
        }

        return null;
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

    private static Uri? FindNode(ClusterTopologyResponse view, string nodeId)
    {
        foreach (var node in CollectionsMarshal.AsSpan(view.Nodes))
        {
            if (string.Equals(node.NodeId, nodeId, StringComparison.Ordinal))
                return new Uri(node.NativeAddress);
        }

        return null;
    }

    private static (string GroupId, ulong Epoch, string[] Voters)? FindOwnership(ClusterTopologyResponse view, ulong hash, ulong minimumEpoch)
    {
        foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
        {
            if (hash < Coverage.Boundary(range.Start) || hash >= Coverage.Upper(view, range) || range.Epoch < minimumEpoch)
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

    private static async Task<ClusterTopologyResponse?> ReadViewAsync(CacheWireClient client, CancellationToken token, DateTime? deadline = null)
    {
        try
        {
            return await client.ReadTopologyAsync(2, token, deadline).ConfigureAwait(false);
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

    internal readonly record struct Interval(UInt128 Start, UInt128 End, string Group, string Id, ulong Epoch);

    internal sealed record InitialMap(string Cluster, ulong Revision, Interval[] Ownership)
    {
        internal string Companion(string key)
        {
            var hash = RangePartitioner.Hash(key);
            foreach (var range in Ownership)
            {
                if (hash < range.Start || hash >= range.End)
                    continue;

                for (var i = 0; i < 65536; i++)
                {
                    var candidate = string.Create(CultureInfo.InvariantCulture, $"{key}-companion-{i}");
                    var other = RangePartitioner.Hash(candidate);
                    if (other >= range.Start && other < range.End && other != hash)
                        return candidate;
                }
            }

            throw new InvalidOperationException("No distinct companion hash was found in the initial range.");
        }

        internal string ExpansionKey()
        {
            // Select a key in the last right child so all previous transfers have settled.
            var parent = Ownership[^1];
            var lower = parent.Start + ((UInt128.One << 64) / uint.CreateChecked(Ownership.Length + 1)) + 1;
            for (var i = 0; i < 65536; i++)
            {
                var candidate = string.Create(CultureInfo.InvariantCulture, $"expansion-{i}");
                var hash = RangePartitioner.Hash(candidate);
                if (hash >= lower && hash < parent.End)
                    return candidate;
            }

            throw new InvalidOperationException("No key in the transferred child of the final founder.");
        }
    }

    internal static class Balance
    {
        internal static async Task<ClusterTopologyResponse?> ReadAsync(Uri endpoint, DateTime end, CancellationToken token)
        {
            // Dispose even a timed-out session before opening another connection to this same process.
            using var channel = new PublicBinaryChannel(endpoint);
            return await new CacheWireClient(channel).ReadTopologyAsync(2, token, end).ConfigureAwait(false);
        }

        internal static async Task<ClusterTopologyResponse?> ReadSettledAsync(Uri endpoint, DateTime end, CancellationToken token)
        {
            var view = await ReadAsync(endpoint, end, token).ConfigureAwait(false);
            if (view == null || !Balanced(view, view.Nodes.Count))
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

        internal static async Task<ClusterTopologyResponse> WaitAsync(
            (Uri Endpoint, int Replicas, ulong MinimumRevision) target,
            TimeSpan bound,
            TimeProvider clock,
            Func<Uri, DateTime, CancellationToken, Task<ClusterTopologyResponse?>> read,
            CancellationToken token,
            InitialMap? initial = null)
        {
            using var deadline = new TimedCancellation(bound, clock, token);
            var lastReport = clock.GetTimestamp();
            var lastMove = lastReport;
            UInt128 completed = 0;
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
                    if (Balanced(view, target.Replicas + 1) && view is { } balanced && balanced.Revision >= target.MinimumRevision)
                        return balanced;

                    var moved = initial != null && view != null ? MovedHashes(initial, view, false) : 0;
                    if (moved > completed)
                    {
                        completed = moved;
                        lastMove = clock.GetTimestamp();
                    }

                    if (clock.GetElapsedTime(lastReport) >= TimeSpan.FromSeconds(20))
                    {
                        await TestLog.Output.WriteLineAsync(Describe(target, attempts, last, lastFailure).AsMemory(), token).ConfigureAwait(false);
                        lastReport = clock.GetTimestamp();
                    }

                    if (clock.GetElapsedTime(lastMove) >= TimeSpan.FromMinutes(5))
                        throw new TimeoutException($"RF{target.Replicas} expansion stopped advancing after {completed} hash moves.");

                    await Task.Delay(TimeSpan.FromSeconds(1), clock, deadline.Token).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException error) when (deadline.IsCancellationRequested && !token.IsCancellationRequested)
            {
                throw new TimeoutException($"Balance did not converge within {bound}. {Describe(target, attempts, last, lastFailure)}", error);
            }
        }

        private static bool Balanced(ClusterTopologyResponse? view, int groups)
        {
            if (view == null || groups == 0 || view.Groups.Count != groups || view.Overlays.Count != 0)
                return false;

            var (_, _, planned) = Coverage.CountHashes(view);
            return planned && Coverage.AllGroupsServe(view, groups);
        }

        private static async Task<bool> ConfirmsRevisionAsync(Uri endpoint, ClusterScanRequest request, DateTime end, CancellationToken token)
        {
            try
            {
                using var channel = new PublicBinaryChannel(endpoint);
                var fence = await channel.ExchangeAsync(BinaryOperation.ClusterScan, request, ClusterScanResponse.Parser, end, token).ConfigureAwait(false);
                return fence.Revision == request.Revision;
            }
            catch (ServerCallException error) when (error.StatusCode is FrameStatus.Aborted or FrameStatus.FailedPrecondition or FrameStatus.Unavailable
                                                        or FrameStatus.DeadlineExceeded)
            {
                return false;
            }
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
                var (smallest, largest, _) = Coverage.CountHashes(view);
                _ = report.Append(CultureInfo.InvariantCulture, $"Range balance progress: revision {view.Revision}, smallest {smallest}, largest {largest}. ");
                foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
                {
                    if (group.LeaderTerm < 2 || FindNode(view, group.LeaderNodeId) == null)
                        _ = report.Append(CultureInfo.InvariantCulture, $"Waiting for leader of {group.GroupId} (term {group.LeaderTerm}). ");
                }
            }

            return report.Append(
                CultureInfo.InvariantCulture,
                $"RF{target.Replicas} endpoint {target.Endpoint}, attempts {attempts}, groups {view.Groups.Count}, minimum revision {target.MinimumRevision}.").ToString();
        }

        private static async Task<(ClusterTopologyResponse? View, ServerCallException? Failure)> ReadAttemptAsync(
            Func<Uri, DateTime, CancellationToken, Task<ClusterTopologyResponse?>> read,
            Uri endpoint,
            DateTime end,
            CancellationToken token)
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
    }

    internal static class Diagnostics
    {
        internal static async Task<Observation> CaptureAsync(Uri observer, CancellationToken token)
        {
            try
            {
                using var channel = new PublicBinaryChannel(observer);
                var view = await new CacheWireClient(channel).ReadTopologyAsync(2, token).ConfigureAwait(false);
                return new Observation(view, null);
            }
            catch (Exception error) when (error is ServerCallException or OperationCanceledException)
            {
                return new Observation(null, error.Message);
            }
        }

        internal static async Task<string> ReadObservationAsync(Uri observer, string key, CancellationToken token) =>
            (await CaptureAsync(observer, token).ConfigureAwait(false)).DescribeKey(key);

        internal static async Task<JsonObject> ReadPlacementAsync(Uri endpoint, int replicas, CancellationToken token)
        {
            using var channel = new PublicBinaryChannel(endpoint);
            var view = await new CacheWireClient(channel).ReadTopologyAsync(2, token).ConfigureAwait(false);
            var owners = new HashSet<string>(StringComparer.Ordinal);
            foreach (var route in CollectionsMarshal.AsSpan(view.Ranges))
                _ = owners.Add(route.GroupId);

            return new JsonObject
            {
                ["revision"] = view.Revision,
                ["mapRevision"] = view.MapRevision,
                ["groups"] = view.Groups.Count,
                ["owners"] = owners.Count,
                ["ranges"] = view.Ranges.Count,
                ["overlays"] = view.Overlays.Count,
                ["voters"] = Coverage.VerifyVoters(view, replicas),
            };
        }

        internal readonly record struct Observation(ClusterTopologyResponse? View, string? Error)
        {
            internal string DescribeKey(string key)
            {
                if (View is not { } view)
                    return $"Topology unavailable for {key}: {Error}";

                var hash = RangePartitioner.Hash(key);
                var placement = FindOwnership(view, hash, 0);
                var leader = placement is { } owner ? FindLeader(view, owner.GroupId) : null;
                var report = new StringBuilder();
                _ = report.AppendLine(
                    CultureInfo.InvariantCulture,
                    $"Topology revision {view.Revision}, nodes {view.Nodes.Count}, ranges {view.Ranges.Count}. Hash {hash}, owner {placement?.GroupId}, epoch {placement?.Epoch}, leader {leader?.Endpoint}, term {leader?.Term}.");
                foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
                    _ = report.AppendLine(CultureInfo.InvariantCulture, $"Range {range.RangeId} start={Coverage.Boundary(range.Start)} group={range.GroupId} epoch={range.Epoch}");

                foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
                {
                    _ = report.Append(CultureInfo.InvariantCulture, $"Group {group.GroupId}, leader {group.LeaderNodeId}, term {group.LeaderTerm}, voters:");
                    foreach (var voter in CollectionsMarshal.AsSpan(group.Voters))
                        _ = report.Append(' ').Append(voter.NodeId);

                    _ = report.AppendLine();
                }

                return report.ToString();
            }
        }
    }

    internal static class Routing
    {
        internal static async Task<Func<string, Uri>> CaptureRoutingAsync(Uri endpoint, int expectedGroups, CancellationToken token)
        {
            var view = await ReadServingGroupsAsync(endpoint, expectedGroups, null, token).ConfigureAwait(false);
            var ownership = Coverage.ReadCoverage(view);
            var routes = new (UInt128 End, Uri Leader)[ownership.Length];
            for (var i = 0; i < routes.Length; i++)
            {
                var range = ownership[i];
                if (FindLeader(view, range.Group) is not { } leader)
                    throw new InvalidOperationException("Missing serving leader.");
                routes[i] = (range.End, leader.Endpoint);
            }

            return Resolve;

            Uri Resolve(string key)
            {
                var hash = RangePartitioner.Hash(key);
                foreach (var (end, endpoint) in routes)
                {
                    if (hash < end)
                        return endpoint;
                }

                throw new InvalidOperationException("Incomplete serving map.");
            }
        }

        internal static async Task<ClusterTopologyResponse> ReadServingGroupsAsync(Uri endpoint, int expectedGroups, string? credential, CancellationToken token)
        {
            using var channel = new PublicBinaryChannel(endpoint, credential);
            var client = new CacheWireClient(channel);
            using var deadline = new TimedCancellation(TimeSpan.FromSeconds(35), TimeProvider.System, token);
            while (true)
            {
                deadline.Token.ThrowIfCancellationRequested();
                var view = await ReadViewAsync(client, deadline.Token).ConfigureAwait(false);
                if (view != null && Coverage.AllGroupsServe(view, expectedGroups))
                    return view;

                await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, deadline.Token).ConfigureAwait(false);
            }
        }
    }

    private static class Coverage
    {
        internal static bool AllGroupsServe(ClusterTopologyResponse view, int expectedGroups)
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

        internal static UInt128 Boundary(ReadOnlyMemory<byte> bytes, bool final = false) => RangeBoundaryCodec.TryRead(bytes.Span, final, out var value)
            ? value
            : throw new InvalidOperationException("Malformed range boundary.");

        internal static (UInt128 Smallest, UInt128 Largest, bool Planned) CountHashes(ClusterTopologyResponse view)
        {
            var totals = new SortedDictionary<string, UInt128>(StringComparer.Ordinal);
            foreach (var group in CollectionsMarshal.AsSpan(view.Groups))
            {
                if (!Guid.TryParseExact(group.GroupId, "N", out var id) || id == Guid.Empty || group.Configuration == 0)
                    throw new InvalidOperationException("Invalid group identity or voting configuration.");

                totals.Add(group.GroupId, 0);
            }

            foreach (var range in ReadCoverage(view))
                totals[range.Group] += range.End - range.Start;

            var smallest = UInt128.MaxValue;
            UInt128 largest = 0;
            var planned = true;
            var share = RangeBoundaryCodec.EndOfSpace / uint.CreateChecked(totals.Count);
            var remainder = int.CreateChecked(RangeBoundaryCodec.EndOfSpace % uint.CreateChecked(totals.Count));
            foreach (var hashes in totals.Values)
            {
                smallest = UInt128.Min(smallest, hashes);
                largest = UInt128.Max(largest, hashes);
                planned &= hashes == share + (remainder-- > 0 ? 1U : 0U);
            }

            return (smallest, largest, planned);
        }

        internal static (JsonObject Groups, JsonObject Configurations) GroupDetails(ClusterTopologyResponse view, int replicas)
        {
            var groups = new JsonObject();
            var configurations = new JsonObject();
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

                UInt128 count = 0;
                foreach (var range in CollectionsMarshal.AsSpan(view.Ranges))
                {
                    if (string.Equals(range.GroupId, group.GroupId, StringComparison.Ordinal))
                        count += Upper(view, range) - Boundary(range.Start);
                }

                configurations.Add(group.GroupId, JsonValue.Create(group.Configuration));
                groups.Add(
                    group.GroupId,
                    new JsonObject
                    {
                        ["hashes"] = count.ToString(CultureInfo.InvariantCulture),
                        ["configuration"] = group.Configuration,
                        ["leader"] = group.LeaderNodeId,
                        ["term"] = group.LeaderTerm,
                    });
            }

            return servingVoters.Count != replicas + 1
                ? throw new InvalidOperationException("The admitted process does not participate in the serving replica groups.")
                : (groups, configurations);
        }

        internal static Interval[] ReadCoverage(ClusterTopologyResponse view)
        {
            if (view.Version != 2 || view.Revision == 0 || view.MapRevision == 0 || view.MapRevision > view.Revision || !Guid.TryParseExact(view.ClusterId, "N", out var cluster) ||
                cluster == Guid.Empty)
                throw new InvalidOperationException("Missing v2 cluster identity or revision.");

            var ids = new HashSet<Guid>();
            var ownership = new Interval[view.Ranges.Count];
            UInt128 covered = 0;
            for (var index = 0; index < ownership.Length; index++)
            {
                var range = view.Ranges[index];
                var end = Upper(view, range);
                if (range.FirstSlot != 0 || range.EndSlot != 0 || Boundary(range.Start) != covered || end <= covered || range.Epoch == 0 ||
                    !Guid.TryParseExact(range.RangeId, "N", out var id) || id == Guid.Empty || !ids.Add(id))
                    throw new InvalidOperationException("Invalid range identity, epoch, gap or overlap in the published map.");

                ownership[index] = new Interval(covered, end, range.GroupId, range.RangeId, range.Epoch);
                covered = end;
            }

            return covered != RangeBoundaryCodec.EndOfSpace ? throw new InvalidOperationException("Expected full coverage of the hash space.") : ownership;
        }

        internal static UInt128 Upper(ClusterTopologyResponse view, ClusterTopologyRange range) => Boundary(range.End, ReferenceEquals(range, view.Ranges[^1]));

        internal static void ValidateLineage(in Interval current, in Interval old, bool changed, HashSet<string> founders)
        {
            // One split per founder, followed by a single transfer of one child to the new group.
            if (current.Start < old.Start || current.End > old.End || string.Equals(old.Id, current.Id, StringComparison.Ordinal) ||
                current.Epoch != old.Epoch + (changed ? 2UL : 1UL) || changed == founders.Contains(current.Group))
                throw new InvalidOperationException("Unexpected range lineage, epoch or destination during first expansion.");
        }

        internal static JsonObject VerifyVoters(ClusterTopologyResponse view, int replicas)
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
    }

    private sealed class CutoverTrace
    {
        private readonly StringBuilder _timeline = new();
        private int _polls;
        private int _unavailable;

        internal ulong Revision { get; private set; }

        public override string ToString() => $"[polls={_polls} unavailable={_unavailable} {_timeline}]";

        internal void Observe(ClusterTopologyResponse? view, ulong hash, long started)
        {
            _polls++;
            if (view == null)
            {
                _unavailable++;
                return;
            }

            if (Revision == view.Revision && _timeline.Length > 0)
                return;

            Revision = view.Revision;
            var owner = FindOwnership(view, hash, 0);
            var leader = owner is { } route ? FindLeader(view, route.GroupId) : null;
            _ = _timeline.Append(
                CultureInfo.InvariantCulture,
                $"{Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0}ms rev={Revision} ranges={view.Ranges.Count} owner={owner?.GroupId} epoch={owner?.Epoch} leader={leader?.Endpoint} term={leader?.Term} | ");
        }
    }
}
