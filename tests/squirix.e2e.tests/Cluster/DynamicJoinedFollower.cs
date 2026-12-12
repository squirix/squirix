using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.Globalization;
using System.IO;
using System.Net.Http;
using System.Runtime.InteropServices;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.E2ETests.Fixtures;
using Squirix.E2ETests.Fixtures.ProcessHosting;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.Networking;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Cluster;

/// <summary>Verifies a promoted learner wins with older replicas and its successor preserves the acknowledged write.</summary>
internal static class DynamicJoinedFollower
{
    private const string Key = "joined-source-89";
    private const string Confirmed = "acknowledged-on-the-quorum";
    private const string ByJoiner = "written-by-promoted-replica";
    private const string BySuccessor = "written-after-promoted-exit";

    internal static async Task VerifyAsync(
        (string Directory, Guid ClusterId) deployment,
        (DynamicProcessNode[] Nodes, ServerProcess[] Originals, DynamicProcessNode Candidate, ServerProcess Joined) cluster,
        (ICache<string> Cache, string Name, string Group) register,
        CancellationToken token)
    {
        var (group, epoch, voters) = await DynamicTopologyProbe.ReadOwnershipAsync(cluster.Joined.Uri, Key, 1, token);
        _ = await Assert.That(group).IsEqualTo(register.Group);
        _ = await Assert.That(voters.Length).IsEqualTo(cluster.Originals.Length);
        _ = await Assert.That(Array.IndexOf(voters, cluster.Candidate.NodeId)).IsGreaterThanOrEqualTo(0);
        var incumbent = await DynamicTopologyProbe.FindLeaderAsync(cluster.Joined.Uri, Key, epoch, null, token);
        var previous = Array.Find(cluster.Originals, node => node.Uri == incumbent.Endpoint);
        _ = await Assert.That(previous).IsNotNull();
        var follower = (Leader: previous!, Group: group, Peer: cluster.Candidate.NodeId);
        await WaitForCurrentCopyAsync(follower, token);
        var (stale, fresh) = PickOtherVoters(cluster.Nodes, voters, incumbent.Endpoint);
        await StopAsync(cluster.Originals, stale, token);
        _ = await Assert.That(await DynamicTopologyProbe.FindLeaderAsync(cluster.Joined.Uri, Key, epoch, null, token)).IsEqualTo(incumbent);
        await WaitForCurrentCopyAsync(follower, token);
        await register.Cache.SetAsync(Key, Confirmed, cancellationToken: token);

        // The write now survives on the exact live quorum. Leave the joining replica as its only live member.
        await previous!.StopAsync(token);
        await StopAsync(cluster.Originals, fresh, token);
        var restored = new Task<ServerProcess>[stale.Length];
        for (var i = 0; i < stale.Length; i++)
            restored[i] = cluster.Nodes[stale[i]].StartAsync(deployment.Directory, deployment.ClusterId, null, voters.Length, token);

        try
        {
            var survivors = await Task.WhenAll(restored);
            var elected = await DynamicTopologyProbe.FindLeaderAsync(cluster.Joined.Uri, Key, epoch, incumbent.Endpoint, token);
            _ = await Assert.That(elected.Endpoint).IsEqualTo(cluster.Joined.Uri);
            _ = await Assert.That(elected.Term).IsGreaterThan(incumbent.Term);
            var record = await Eventually.SucceedsAsync(
                register.Cache,
                static (cache, stopping) => cache.GetValueAsync(Key, stopping),
                TimeSpan.FromSeconds(30),
                [],
                token);
            _ = await Assert.That(record.Value).IsEqualTo(Confirmed);
            await register.Cache.SetAsync(Key, ByJoiner, cancellationToken: token);
            var written = await Eventually.SucceedsAsync(
                register.Cache,
                static (cache, stopping) => cache.GetValueAsync(Key, stopping),
                TimeSpan.FromSeconds(20),
                [],
                token);
            _ = await Assert.That((written.Found, written.Value)).IsEqualTo((true, ByJoiner));
            await DynamicRouteMetrics.VerifyDirectReadAsync([cluster.Joined, .. survivors], null, (register.Cache, Key, ByJoiner), token);
            var incumbentNode = cluster.Nodes[Array.IndexOf(cluster.Originals, previous)];
            await using var rejoined = await incumbentNode.StartAsync(deployment.Directory, deployment.ClusterId, null, voters.Length, token);
            var replacement = await VerifyAfterJoinerLossAsync(
                (cluster.Joined, rejoined, incumbentNode.NodeId), (group, epoch, elected.Term), (register.Cache, register.Name), survivors, token);
            await SaveAsync(deployment.Directory, (group, epoch, voters), (incumbent, elected, replacement), cluster.Nodes, stale, token);
        }
        finally
        {
            foreach (var started in restored)
            {
                if (started.IsCompletedSuccessfully)
                    await (await started).DisposeAsync();
            }
        }
    }

    internal static async Task<(string GroupId, ulong Epoch, string[] Voters)> WaitForCutoverAsync(
        ServerProcess[] originals, ServerProcess joined, string key, ulong minimumEpoch, CancellationToken token)
    {
        try
        {
            return await DynamicTopologyProbe.ReadOwnershipAsync(joined.Uri, key, minimumEpoch, token);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            using var diagnostics = CancellationTokenSource.CreateLinkedTokenSource(token);
            diagnostics.CancelAfter(TimeSpan.FromSeconds(3));
            ServerProcess[] nodes = [.. originals, joined];
            var views = new Task<string>[nodes.Length];
            for (var i = 0; i < nodes.Length; i++)
                views[i] = DynamicTopologyProbe.DescribeAsync(nodes[i].Uri, key, diagnostics.Token);

            Task observed = Task.WhenAll(views);
            await observed.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
            for (var i = 0; i < nodes.Length; i++)
            {
                var view = views[i].IsCompletedSuccessfully
                    ? await views[i]
                    : views[i].Exception?.GetBaseException().Message ?? "No topology response.";
                var role = nodes[i] == joined ? "joining node" : "original node";
                await Console.Out.WriteLineAsync($"Cutover timeout at {role} {nodes[i].Uri}: {view}".AsMemory(), token);
            }

            throw;
        }
    }

    internal static Task WaitForCurrentCopyAsync((ServerProcess Leader, string Group, string Peer) follower, CancellationToken token) =>
        follower.WaitUntilValueAsync(static (state, stopping) => FollowerIsCurrentAsync(state, stopping), TimeSpan.FromSeconds(25), token);

    private static async Task<(Uri Endpoint, ulong Term, ulong JoinerTermAtStop, long FaultAt, long RecoveredAt, long WrittenAt)> VerifyAfterJoinerLossAsync(
        (ServerProcess Joiner, ServerProcess Incumbent, string IncumbentId) live,
        (string Group, ulong Epoch, ulong JoinerTerm) placement,
        (ICache<string> Cache, string Name) register,
        ServerProcess[] survivors,
        CancellationToken token)
    {
        await WaitForCurrentCopyAsync((live.Joiner, placement.Group, live.IncumbentId), token);
        var (joinerTermAtStop, found, value) = await DynamicLeaderNativeProbe.ReadFromLeaderAsync(
            live.Joiner.Uri, (placement.Group, placement.Epoch), register.Name, Key, token);
        _ = await Assert.That(found).IsTrue();
        _ = await Assert.That(value).IsEqualTo(ByJoiner);
        _ = await Assert.That(joinerTermAtStop).IsGreaterThanOrEqualTo(placement.JoinerTerm);
        var faultAt = Stopwatch.GetTimestamp();
        await live.Joiner.StopAsync(token);
        var (endpoint, term) = await DynamicTopologyProbe.FindLeaderAsync(live.Incumbent.Uri, Key, placement.Epoch, live.Joiner.Uri, token, joinerTermAtStop);
        _ = await Assert.That(term).IsGreaterThan(joinerTermAtStop);
        var current = await Eventually.SucceedsAsync(
            register.Cache, static (reader, stopping) => reader.GetValueAsync(Key, stopping), TimeSpan.FromSeconds(20), [], token);
        _ = await Assert.That((current.Found, current.Value)).IsEqualTo((true, ByJoiner));
        var recoveredAt = Stopwatch.GetTimestamp();
        await DynamicRouteMetrics.VerifyDirectReadAsync([live.Incumbent, .. survivors], null, (register.Cache, Key, ByJoiner), token);
        await register.Cache.SetAsync(Key, BySuccessor, cancellationToken: token);
        var writtenAt = Stopwatch.GetTimestamp();
        var confirmed = await DynamicLeaderNativeProbe.ReadFromLeaderAsync(endpoint, (placement.Group, placement.Epoch), register.Name, Key, token);
        _ = await Assert.That(confirmed).IsEqualTo((term, true, BySuccessor));
        return (endpoint, term, joinerTermAtStop, faultAt, recoveredAt, writtenAt);
    }

    private static async ValueTask<bool> FollowerIsCurrentAsync((ServerProcess Leader, string Group, string Peer) state, CancellationToken token)
    {
        try
        {
            using var response = await state.Leader.HttpClient.GetAsync(new Uri(state.Leader.ManagementUri, "/health/ready/details"), token);
            await using var stream = await response.Content.ReadAsStreamAsync(token);
            using var details = await JsonDocument.ParseAsync(stream, cancellationToken: token);
            return FollowerIsCurrent(details.RootElement, state.Group, state.Peer);
        }
        catch (HttpRequestException)
        {
            // The observation is unavailable while the node updates its published replica status.
            return false;
        }
    }

    private static bool FollowerIsCurrent(JsonElement details, string groupId, string nodeId)
    {
        foreach (var group in details.GetProperty("replicaGroups").EnumerateArray())
        {
            if (!string.Equals(group.GetProperty("groupId").GetString(), groupId, StringComparison.Ordinal))
                continue;

            foreach (var copy in group.GetProperty("copies").EnumerateArray())
            {
                if (string.Equals(copy.GetProperty("nodeId").GetString(), nodeId, StringComparison.Ordinal))
                {
                    return string.Equals(copy.GetProperty("state").GetString(), "ready", StringComparison.Ordinal) &&
                           copy.GetProperty("lagEntries").GetUInt64() == 0;
                }
            }
        }

        return false;
    }

    private static (int[] Stale, int[] Fresh) PickOtherVoters(DynamicProcessNode[] nodes, string[] voters, Uri incumbent)
    {
        var others = new List<int>(voters.Length - 2);
        for (var i = 0; i < nodes.Length; i++)
        {
            if (Array.IndexOf(voters, nodes[i].NodeId) >= 0 && nodes[i].Uri != incumbent)
                others.Add(i);
        }

        if (others.Count != voters.Length - 2)
            throw new InvalidOperationException("Expected the incumbent and the promoted joining replica in the committed configuration.");

        var stale = (voters.Length - 1) / 2;
        var indices = CollectionsMarshal.AsSpan(others);
        return ([.. indices[..stale]], [.. indices[stale..]]);
    }

    private static Task StopAsync(ServerProcess[] processes, int[] indices, CancellationToken token)
    {
        var tasks = new Task[indices.Length];
        for (var i = 0; i < indices.Length; i++)
            tasks[i] = processes[indices[i]].StopAsync(token);

        return Task.WhenAll(tasks);
    }

    private static async Task SaveAsync(
        string directory,
        (string Group, ulong Epoch, string[] Voters) placement,
        ((Uri Endpoint, ulong Term) Old, (Uri Endpoint, ulong Term) New, (Uri Endpoint, ulong Term, ulong JoinerTermAtStop, long FaultAt, long RecoveredAt, long WrittenAt) Successor) election,
        DynamicProcessNode[] nodes,
        int[] stale,
        CancellationToken token)
    {
        var results = Environment.GetEnvironmentVariable("SQUIRIX_DYNAMIC_TEST_RESULTS") ?? directory;
        _ = Directory.CreateDirectory(results);
        var voters = new JsonArray();
        foreach (var voter in placement.Voters)
        {
            JsonNode? entry = JsonValue.Create(voter);
            voters.Add(entry);
        }

        var returned = new JsonArray();
        foreach (var index in stale)
        {
            JsonNode? entry = JsonValue.Create(nodes[index].NodeId);
            returned.Add(entry);
        }

        var record = new JsonObject
        {
            ["key"] = Key,
            ["group"] = placement.Group,
            ["epoch"] = placement.Epoch,
            ["voters"] = voters,
            ["staleVotersRestarted"] = returned,
            ["killedIncumbent"] = election.Old.Endpoint.AbsoluteUri,
            ["incumbentTerm"] = election.Old.Term,
            ["electedJoiner"] = election.New.Endpoint.AbsoluteUri,
            ["joinedTerm"] = election.New.Term,
            ["joinerTermAtStop"] = election.Successor.JoinerTermAtStop,
            ["joinerStoppedAt"] = election.Successor.FaultAt,
            ["successor"] = election.Successor.Endpoint.AbsoluteUri,
            ["successorTerm"] = election.Successor.Term,
            ["recoveredReadAt"] = election.Successor.RecoveredAt,
            ["successorWriteAt"] = election.Successor.WrittenAt,
            ["successorReadback"] = BySuccessor,
        };
        var file = string.Create(CultureInfo.InvariantCulture, $"{placement.Voters.Length}-replicas-joined-follower.json");
        await File.WriteAllTextAsync(Path.Join(results, file), record.ToJsonString(), token);
    }
}
