using System;
using System.Collections.Generic;
using System.Globalization;
using System.IO;
using System.Text.Json;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;

namespace Squirix.E2ETests.Cluster;

public sealed partial class ManagementProcessTests
{
    private static class Membership
    {
        internal static async Task ExpandAsync((ServerProcess Leader, string Secret) catalog, Uri seed, CancellationToken token)
        {
            var topology = await ConfigurePolicyAsync(catalog, Scenario.Expand, token);
            var cluster = topology.GetProperty("clusterId").GetGuid();
            var voters = new JsonArray();
            foreach (var member in topology.GetProperty("members").EnumerateArray())
            {
                JsonNode voter = Identity(member);
                voters.Add(voter);
            }

            var declaration = new JsonObject
            {
                ["clusterId"] = cluster,
                ["operationId"] = Guid.NewGuid(),
                ["preferredLeaderId"] = "n1",
                ["voters"] = voters,
            };
            var accepted = await SubmitAsync(catalog, "groups", declaration, token);
            var ready = await WaitAsync(catalog, accepted, token);
            var group = ready.GetProperty("groupId").GetGuid();
            var snapshot = await ReadAsync(catalog.Leader, catalog.Secret, token, "snapshot?consistency=confirmed");
            var before = snapshot.GetProperty("topology");
            foreach (var route in before.GetProperty("ranges").EnumerateArray())
                _ = await Assert.That(route.GetProperty("ownerGroupId").GetGuid()).IsNotEqualTo(group);

            var expansion = new JsonObject
            {
                ["clusterId"] = cluster,
                ["expectedCatalogRevision"] = before.GetProperty("catalogRevision").GetString(),
                ["expectedPolicyRevision"] = snapshot.GetProperty("placement").GetProperty("policyRevision").GetString(),
                ["targetGroupId"] = group,
            };
            var started = await SubmitAsync(catalog, "expansions", expansion, token);
            var completed = await WaitAsync(catalog, started, token);
            _ = await Assert.That(completed.GetProperty("stage").GetString()).IsEqualTo("Completed");
            _ = await Assert.That(completed.GetProperty("targetGroupId").GetGuid()).IsEqualTo(group);
            var after = await ReadAsync(catalog.Leader, catalog.Secret, token, "topology?consistency=confirmed");
            await DynamicTopologyProbe.WaitForServingGroupsAsync(seed, 9, token);
            var owners = new HashSet<Guid>();
            UInt128 cursor = 0;
            foreach (var route in after.GetProperty("ranges").EnumerateArray())
            {
                var start = UInt128.Parse(route.GetProperty("startInclusive").GetString()!, CultureInfo.InvariantCulture);
                var end = UInt128.Parse(route.GetProperty("endExclusive").GetString()!, CultureInfo.InvariantCulture);
                _ = await Assert.That(start).IsEqualTo(cursor);
                var key = DynamicTopologyProbe.FindRangeKey("expanded-", start, end)!;
                var (actual, _, _) = await DynamicTopologyProbe.ReadOwnershipAsync(seed, key, 1, token);
                _ = await Assert.That(Guid.Parse(actual)).IsEqualTo(route.GetProperty("ownerGroupId").GetGuid());
                _ = owners.Add(Guid.Parse(actual));
                cursor = end;
            }

            _ = await Assert.That(cursor).IsEqualTo((UInt128)1 << 64);
            _ = await Assert.That(owners.Contains(group)).IsTrue();
            _ = await Assert.That(owners.Count).IsEqualTo(9);
        }

        internal static async Task MoveAsync(
            (ServerProcess Leader, string Secret) catalog,
            SquirixClientOptions options,
            (string Root, Guid Cluster, DynamicProcessNode Seed) deployment,
            CancellationToken token)
        {
            var (root, cluster, seed) = deployment;
            using var candidate = new DynamicProcessNode("n4");
            await File.WriteAllBytesAsync(Path.Join(root, "n4.pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
            await using var sdk = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
            var cache = await sdk.GetCacheAsync<string>("markers", token);
            var keys = await DynamicTopologyProbe.ReadGroupKeysAsync(seed.Uri, 8, token);
            foreach (var pair in keys)
                await cache.SetAsync(pair.Value, pair.Key, cancellationToken: token);

            string key;
            await using (var joined = await candidate.JoinAsync(root, cluster, seed, 3, token))
            {
                var topology = await ConfigurePolicyAsync(catalog, Scenario.Move, token);
                var member = await ReadAsync(catalog.Leader, catalog.Secret, token, "node?nodeId=n4&consistency=confirmed");
                var latest = await ReadAsync(catalog.Leader, catalog.Secret, token, "topology?consistency=confirmed");
                var enrollment = Enrollment(latest, member);
                var enrolled = await SubmitAsync(catalog, "placement/host", enrollment, token);
                _ = await Assert.That(enrolled.GetProperty("code").GetString()).IsEqualTo("applied");
                var group = topology.GetProperty("dataGroups")[0].GetProperty("groupId").GetGuid();
                key = keys[group.ToString("N")];
                var (_, _, before) = await DynamicTopologyProbe.ReadOwnershipAsync(seed.Uri, key, 1, token);
                _ = await Assert.That(Array.IndexOf(before, candidate.NodeId)).IsEqualTo(-1);
                await ReplaceAsync(catalog, member, group, token);
                var (_, _, after) = await DynamicTopologyProbe.ReadOwnershipAsync(seed.Uri, key, 1, token);
                _ = await Assert.That(Array.IndexOf(after, candidate.NodeId)).IsGreaterThanOrEqualTo(0);
                _ = await Assert.That((await cache.GetValueAsync(key, token)).Value).IsEqualTo(group.ToString("N"));
                await CheckCapacityAsync(catalog, member, cluster, token);
                using var spare = new DynamicProcessNode("n5");
                await File.WriteAllBytesAsync(Path.Join(root, "n5.pfx"), SharedClusterCertificates.GetNodePfx(spare.NodeId), token);
                await using var replacement = await spare.JoinAsync(root, cluster, seed, 3, token);
                var admitted = await ReadAsync(catalog.Leader, catalog.Secret, token, "node?nodeId=n5&consistency=confirmed");
                var current = await ReadAsync(catalog.Leader, catalog.Secret, token, "topology?consistency=confirmed");
                var capacity = await SubmitAsync(catalog, "placement/host", Enrollment(current, admitted), token);
                _ = await Assert.That(capacity.GetProperty("code").GetString()).IsEqualTo("applied");
                await RemoveAsync(catalog, member, cluster, token);
                foreach (var pair in keys)
                    _ = await Assert.That((await cache.GetValueAsync(pair.Value, token)).Value).IsEqualTo(pair.Key);
            }

            await VerifyRetiredAsync(catalog, deployment, candidate, key, token);
        }

        private static async Task VerifyRetiredAsync(
            (ServerProcess Leader, string Secret) catalog,
            (string Root, Guid Cluster, DynamicProcessNode Seed) deployment,
            DynamicProcessNode candidate,
            string key,
            CancellationToken token)
        {
            await using var old = await candidate.StartBeforeReadyAsync(deployment.Root, deployment.Cluster, null, 3, token);
            using var ready = await old.HttpClient.GetAsync(new Uri(old.ManagementUri, "/health/ready"), token);
            _ = await Assert.That(ready.StatusCode).IsEqualTo(System.Net.HttpStatusCode.ServiceUnavailable);
            _ = await DynamicMinorityNativeProbe.VerifyIsolatedAsync(old.Uri, null, "markers", key, token);
            var view = await ReadAsync(catalog.Leader, catalog.Secret, token, "topology?consistency=confirmed");
            foreach (var active in view.GetProperty("members").EnumerateArray())
                _ = await Assert.That(active.GetProperty("nodeId").GetString()).IsNotEqualTo(candidate.NodeId);
        }

        private static async Task ReplaceAsync((ServerProcess Leader, string Secret) catalog, JsonElement member, Guid group, CancellationToken token)
        {
            var latest = await ReadAsync(catalog.Leader, catalog.Secret, token, "topology?consistency=confirmed");
            var replaced = latest.GetProperty("members")[2];
            var request = new JsonObject
            {
                ["clusterId"] = latest.GetProperty("clusterId").GetGuid(),
                ["operationId"] = Guid.NewGuid(),
                ["expectedCatalogRevision"] = latest.GetProperty("catalogRevision").GetString(),
                ["groupId"] = group,
                ["admissionId"] = member.GetProperty("admissionId").GetGuid(),
                ["target"] = Identity(member),
                ["replacedVoter"] = Identity(replaced),
            };
            var accepted = await SubmitAsync(catalog, "replica-assignments", request, token);
            var moved = await WaitAsync(catalog, accepted, token);
            _ = await Assert.That(moved.GetProperty("stage").GetString()).IsEqualTo("Promoted");
        }

        private static async Task CheckCapacityAsync((ServerProcess Leader, string Secret) catalog, JsonElement member, Guid cluster, CancellationToken token)
        {
            // The voter replaced in this group retains its old journal and cannot return as a new learner.
            var request = Identity(member);
            request["operationId"] = Guid.NewGuid();
            request["clusterId"] = cluster;
            var refused = await SubmitAsync(catalog, "removals", request, token);
            _ = await Assert.That(refused.GetProperty("code").GetString()).IsEqualTo("insufficientDataCapacity");
        }

        private static async Task RemoveAsync((ServerProcess Leader, string Secret) catalog, JsonElement member, Guid cluster, CancellationToken token)
        {
            var request = Identity(member);
            request["operationId"] = Guid.NewGuid();
            request["clusterId"] = cluster;
            var accepted = await SubmitAsync(catalog, "removals", request, token);
            var retired = await WaitAsync(catalog, accepted, token);
            _ = await Assert.That(retired.GetProperty("stage").GetString()).IsEqualTo("Removed");
            _ = await Assert.That(retired.GetProperty("remainingGroups").GetInt32()).IsEqualTo(0);
            var retry = await SubmitAsync(catalog, "removals", request, token);
            _ = await Assert.That(retry.GetProperty("operationRef").GetString()).IsEqualTo(retired.GetProperty("operationRef").GetString());
        }

        private static async Task<JsonElement> WaitAsync((ServerProcess Leader, string Secret) catalog, JsonElement accepted, CancellationToken token)
        {
            if (!accepted.TryGetProperty("operationRef", out var reference))
                throw new InvalidOperationException(accepted.ToString());

            while (true)
            {
                var operation = await ReadAsync(catalog.Leader, catalog.Secret, token, "operations/" + reference.GetString() + "?consistency=confirmed");
                if (operation.GetProperty("terminalRevision").ValueKind == JsonValueKind.String)
                    return operation;

                await Task.Delay(200, token);
            }
        }

        private static JsonObject Identity(JsonElement member) => new()
        {
            ["nodeId"] = member.GetProperty("nodeId").GetString(),
            ["incarnation"] = member.GetProperty("incarnation").GetGuid(),
        };

        private static JsonObject Enrollment(JsonElement topology, JsonElement member)
        {
            var body = Identity(member);
            body["clusterId"] = topology.GetProperty("clusterId").GetGuid();
            body["expectedCatalogRevision"] = topology.GetProperty("catalogRevision").GetString();
            body["admissionId"] = member.GetProperty("admissionId").GetGuid();
            body["hostId"] = member.GetProperty("nodeId").GetString();
            body["failureDomain"] = member.GetProperty("nodeId").GetString();
            body["maxReplicas"] = 64;
            body["maxPreferredLeaders"] = 32;
            body["capacity"] = Budget("8589934592", "68719476736", "80000000", "1073741824", "100000");
            body["reservedResources"] = Budget("0", "0", "0", "0", "0");
            body["replicaDemand"] = Budget("67108864", "536870912", "1000000", "8388608", "1000");
            body["foregroundBudget"] = new JsonObject
            {
                ["baselineP99LatencyTicks"] = "10000000",
                ["baselineRequestsPerSecond"] = "10",
                ["diskWriteBytesPerSecond"] = "1073741824",
                ["reservedDiskWriteBytesPerSecond"] = "0",
            };
            return body;
        }

        private static JsonObject Budget(string memory, string disk, string cpu, string network, string flush) => new()
        {
            ["memoryBytes"] = memory,
            ["diskBytes"] = disk,
            ["cpuTicksPerSecond"] = cpu,
            ["networkBytesPerSecond"] = network,
            ["flushDurationTicks"] = flush,
        };
    }
}
