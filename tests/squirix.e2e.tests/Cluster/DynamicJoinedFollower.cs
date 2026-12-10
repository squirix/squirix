using System;
using System.Collections.Generic;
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

/// <summary>Verifies a promoted learner becomes leader when its incumbent exits and only older original copies return.</summary>
internal static class DynamicJoinedFollower
{
    private const string Key = "joined-source-89";
    private const string Confirmed = "acknowledged-on-the-quorum";

    internal static async Task VerifyAsync(
        (string Directory, Guid ClusterId) deployment,
        (DynamicProcessNode[] Nodes, ServerProcess[] Originals, DynamicProcessNode Candidate, ServerProcess Joined) cluster,
        (ICache<string> Cache, string Group) register,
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
            await register.Cache.SetAsync(Key, "written-by-promoted-replica", cancellationToken: token);
            var written = await Eventually.SucceedsAsync(
                register.Cache,
                static (cache, stopping) => cache.GetValueAsync(Key, stopping),
                TimeSpan.FromSeconds(20),
                [],
                token);
            _ = await Assert.That((written.Found, written.Value)).IsEqualTo((true, "written-by-promoted-replica"));
            await DynamicRouteMetrics.VerifyDirectReadAsync([cluster.Joined, .. survivors], null, (register.Cache, Key, "written-by-promoted-replica"), token);
            await SaveAsync(deployment.Directory, (group, epoch, voters), (incumbent, elected), cluster.Nodes, stale, token);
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

    internal static Task WaitForCurrentCopyAsync((ServerProcess Leader, string Group, string Peer) follower, CancellationToken token) =>
        follower.WaitUntilValueAsync(static (state, stopping) => FollowerIsCurrentAsync(state, stopping), TimeSpan.FromSeconds(25), token);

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
        ((Uri Endpoint, ulong Term) Old, (Uri Endpoint, ulong Term) New) election,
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
        };
        var file = string.Create(CultureInfo.InvariantCulture, $"{placement.Voters.Length}-replicas-joined-follower.json");
        await File.WriteAllTextAsync(Path.Join(results, file), record.ToJsonString(), token);
    }
}
