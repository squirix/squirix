using System;
using System.IO;
using System.Text.Json.Nodes;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Client;
using Squirix.Clustering;
using Squirix.Server.TestKit;
using Squirix.Server.TestKit.IO;
using Squirix.Server.TestKit.Mtls;
using Squirix.Server.TestKit.Networking;
using Squirix.Testing.ClusterHosting.Cluster;
using Squirix.Testing.ClusterHosting.Fixtures.ProcessHosting;
using TUnit.Assertions;
using TUnit.Assertions.Extensions;
using TUnit.Core;

namespace Squirix.E2ETests;

/// <summary>Exercises the SDK against three independent JWT-protected catalog voters.</summary>
[NotInParallel]
public sealed class AdministrationTests
{
    /// <summary>Reads confirmed state, pages members and follows a policy change from a snapshot cursor.</summary>
    /// <param name="expand">Whether to grow the cluster or exercise leader failover.</param>
    /// <param name="token">Cancels the cluster lifetime.</param>
    [Test]
    [Arguments(false)]
    [Arguments(true)]
    [Timeout(90_000)]
    public async Task ManagesRunningCatalog(bool expand, CancellationToken token)
    {
        using var root = new TempDirectory("binary-administration");
        var credentials = TestJwtHelper.CreateRandomCredentials();
        int? samplingSeconds = expand ? null : 1;
        using var first = new DynamicProcessNode("n1") { Management = credentials, RangeSamplingSeconds = samplingSeconds };
        using var second = new DynamicProcessNode("n2") { Management = credentials, RangeSamplingSeconds = samplingSeconds };
        using var third = new DynamicProcessNode("n3") { Management = credentials, RangeSamplingSeconds = samplingSeconds };
        DynamicProcessNode[] nodes = [first, second, third];
        var clusterId = Guid.NewGuid();
        var path = Path.Join(root, "genesis.json");
        await DynamicDeployment.WriteGenesisAsync((root, path, clusterId), nodes, token);
        var genesis = JsonNode.Parse(await File.ReadAllTextAsync(path, token))!.AsObject();
        genesis["EnablePlacementEvaluations"] = true;
        await File.WriteAllTextAsync(path, genesis.ToJsonString(), token);
        var starts = new Task<ServerProcess>[nodes.Length];
        for (var index = 0; index < nodes.Length; index++)
            starts[index] = nodes[index].StartAsync(root, clusterId, path, nodes.Length, token);

        try
        {
            var processes = await DynamicProcessNode.AwaitClusterStartupAsync(clusterId, nodes, starts);
            var jwt = ConnectionAuthenticationTests.CreateToken(credentials, TimeSpan.FromMinutes(5), "squirix.cluster.manage");
            if (expand)
            {
                using var candidate = new DynamicProcessNode("n4") { Management = credentials };
                await File.WriteAllBytesAsync(Path.Join(root, "n4.pfx"), SharedClusterCertificates.GetNodePfx(candidate.NodeId), token);
                await using var joined = await candidate.JoinAsync(root, clusterId, first, nodes.Length, token);
                await GrowAsync(nodes, jwt, token);
                return;
            }

            var source = await VerifyLeaderAsync(nodes, clusterId, jwt, token);
            await CheckFailoverAsync(processes, clusterId, jwt, source, token);
        }
        finally
        {
            await DynamicProcessNode.DisposeStartedAsync(starts);
        }
    }

    private static async Task EnrollAsync(ISquirixClient client, CancellationToken token)
    {
        var cluster = client.Cluster;
        var host = (await cluster.GetNodeLimitsAsync("n4", token)).Limits!;
        var founder = (await cluster.GetNodeLimitsAsync("n1", token)).Limits!;
        _ = await Assert.That(founder.AdmissionId).IsNull();
        _ = await Assert.That(founder.IsEnrolled).IsTrue();
        _ = await Assert.That((await cluster.EnrollNodeAsync(founder, token)).Code).IsEqualTo(CommandCode.InvalidAdmission);
        host.HostId = host.NodeId;
        host.FailureDomain = host.NodeId;
        host.MaxReplicas = founder.MaxReplicas;
        host.MaxPreferredLeaders = founder.MaxPreferredLeaders;
        host.Capacity = founder.Capacity;
        host.ReplicaDemand = founder.ReplicaDemand;
        host.DiskWriteBytesPerSecond = 100000000;
        host.BaselineP99LatencyTicks = 100000;
        host.BaselineRequestsPerSecond = 1000;
        var enrolled = await cluster.EnrollNodeAsync(host, token);
        _ = await Assert.That(enrolled.Code).IsEqualTo(CommandCode.Applied);
    }

    private static async Task GrowAsync(DynamicProcessNode[] nodes, string jwt, CancellationToken token)
    {
        var options = new SquirixClientOptions { BearerTokenProvider = _ => ValueTask.FromResult(jwt) };
        foreach (var node in nodes)
            options.Endpoints.Add(node.Uri);

        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var cluster = client.Cluster;
        await EnrollAsync(client, token);
        var read = (await cluster.GetConfirmedTopologyAsync(cancellationToken: token)).Topology!;
        var target = (await cluster.GetNodeAsync("n4", token)).Member!;
        var second = (await cluster.GetNodeAsync("n2", token)).Member!;
        var third = (await cluster.GetNodeAsync("n3", token)).Member!;
        var declaration = await cluster.CreateGroupAsync(target, [target, second, third], token);
        _ = await Assert.That(declaration.Code).IsEqualTo(CommandCode.Completed);
        var policy = (await cluster.GetPlacementAsync(token)).Policy!;
        policy.IsObserveOnly = false;
        policy.AllowsReplicaMoves = true;
        policy.AllowsRangeSplits = true;
        policy.AllowsRangeTransfers = true;
        _ = await Assert.That((await cluster.SetPlacementPolicyAsync(policy, token)).Code).IsEqualTo(CommandCode.Applied);
        var group = (await cluster.GetGroupAsync(declaration.Operation!.GroupId!.Value, token)).Group!;
        var expanded = await cluster.ExpandAsync(group, token);
        _ = await Assert.That(expanded.Code).IsEqualTo(CommandCode.Completed);
        var original = (await cluster.GetGroupAsync(read.DataGroups[0].GroupId!.Value, token)).Group!;
        var moved = await cluster.MoveReplicaAsync(original, third, target, token);
        _ = await Assert.That(moved.Code).IsEqualTo(CommandCode.Completed);
        var updated = (await cluster.GetGroupAsync(original.GroupId!.Value, token)).Group!;
        _ = await Assert.That(updated.VoterIds.Contains(target.NodeId, StringComparer.Ordinal)).IsTrue();
        var transfer = await cluster.TransferLeadershipAsync(updated, target, token);
        _ = await Assert.That(transfer.Code).IsEqualTo(CommandCode.CapabilityUnavailable);
    }

    private static async Task CheckFailoverAsync(ServerProcess[] processes, Guid clusterId, string jwt, Uri source, CancellationToken token)
    {
        var options = new SquirixClientOptions { BearerTokenProvider = _ => ValueTask.FromResult(jwt) };
        foreach (var process in processes)
        {
            if (process.Uri != source)
                options.Endpoints.Add(process.Uri);
        }

        options.Endpoints.Add(source);

        await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
        var local = await client.Cluster.GetSnapshotAsync(clusterId, token);
        var removal = await client.Cluster.RemoveNodeAsync(local.Snapshot!.Topology.Members[0], token);
        _ = await Assert.That(removal.Code).IsEqualTo(CommandCode.InsufficientDataCapacity);
        var policy = (await client.Cluster.GetPlacementAsync(token)).Policy!;
        var request = new RebalanceRequest
        {
            ClusterId = clusterId,
            ExpectedCatalogRevision = policy.CatalogRevision,
            ExpectedPolicyRevision = policy.PolicyRevision,
        };
        var decision = await client.Cluster.RebalanceAsync(request, token);
        _ = await Assert.That(decision.OperationId).IsEqualTo(request.OperationId);
        _ = await Assert.That(decision.Operation).IsNotNull();
        var before = await client.Cluster.GetConfirmedTopologyAsync(clusterId, token);
        var leader = before.Topology!.ReportingNodeId;
        _ = await Assert.That(local.Snapshot.Topology.ReportingNodeId).IsNotEqualTo(leader);
        await VerifySourceAsync(client, local.Snapshot, request.OperationId, token);
        var index = int.Parse(leader.AsSpan(1), System.Globalization.CultureInfo.InvariantCulture) - 1;
        await processes[index].StopAsync(token);
        while (true)
        {
            // The caller explicitly reuses the same request after failover, without a leader read.
            var replay = await client.Cluster.RebalanceAsync(request, token);
            if (replay.Operation is { } retained)
            {
                _ = await Assert.That(retained.OperationRef).IsEqualTo(decision.Operation!.OperationRef);
                _ = await Assert.That(retained.TerminalRevision).IsEqualTo(decision.Operation.TerminalRevision);
                var next = await client.Cluster.GetConfirmedTopologyAsync(clusterId, token);
                _ = await Assert.That(next.Topology!.ReportingNodeId).IsNotEqualTo(leader);
                _ = await Assert.That(next.Topology.ClusterId).IsEqualTo(clusterId);
                return;
            }

            _ = await Assert.That(replay.Code is CommandCode.NotCatalogLeader or CommandCode.QuorumUnavailable or CommandCode.Unknown or CommandCode.CatalogNotReady).IsTrue();
            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, token);
        }
    }

    private static async Task VerifySourceAsync(ISquirixClient client, Snapshot snapshot, Guid operationId, CancellationToken token)
    {
        await foreach (var change in client.Cluster.WatchAsync(snapshot.EventCursor, token))
        {
            _ = await Assert.That(change.ReportingNodeId).IsEqualTo(snapshot.Topology.ReportingNodeId);
            if (change.OperationId == operationId)
                return;
        }

        Assert.Fail("The watch did not resume on the snapshot source.");
    }

    private static async Task<Uri> VerifyLeaderAsync(DynamicProcessNode[] nodes, Guid id, string jwt, CancellationToken token)
    {
        Func<CancellationToken, ValueTask<string>> provider = _ => ValueTask.FromResult(jwt);
        while (true)
        {
            foreach (var node in nodes)
            {
                var options = new SquirixClientOptions { BearerTokenProvider = provider };
                options.Endpoints.Add(node.Uri);
                await using var client = await SquirixClient.ConnectAsync(options, DynamicProcessTls.CreateClientOptions(), token);
                var read = await client.Cluster.GetConfirmedSnapshotAsync(id, token);
                if (!read.IsSuccess)
                {
                    _ = await Assert.That(IsTransient(read.Status)).IsTrue();
                    continue;
                }

                _ = await Assert.That(read.Snapshot.ClusterId).IsEqualTo(id);
                _ = await Assert.That(read.Snapshot.Topology.Members.Length).IsEqualTo(3);
                await CheckObservationsAsync(client, token);
                await CheckPagesAsync(client, token);
                await CheckPolicyAsync(client, token);
                await CheckEvaluationAsync(client, token);
                await CheckCancellationAsync(client, token);
                return node.Uri;
            }

            await Task.Delay(TimeSpan.FromMilliseconds(100), TimeProvider.System, token);
        }
    }

    private static bool IsTransient(ReadStatus status) =>
        status is ReadStatus.NotCatalogLeader or ReadStatus.CatalogNotReady or ReadStatus.QuorumUnavailable;

    private static async Task CheckObservationsAsync(ISquirixClient client, CancellationToken token)
    {
        var cluster = client.Cluster;
        using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1));
        while (await timer.WaitForNextTickAsync(token))
        {
            var read = await cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
            if (IsTransient(read.Status))
                continue;

            _ = await Assert.That(read.Status).IsEqualTo(ReadStatus.Success);
            var snapshot = await Assert.That(read.Snapshot).IsNotNull();
            var group = snapshot.Topology.DataGroups[0];
            if (group.Observation is not { } sample)
                continue;

            var groupId = await Assert.That(group.GroupId).IsNotNull();
            _ = await Assert.That(group.VoterIds.Contains(sample.LeaderId, StringComparer.Ordinal)).IsTrue();
            _ = await Assert.That(sample.Term).IsGreaterThan(0UL);
            _ = await Assert.That(sample.FollowerBacklog.Count).IsEqualTo(2);
            _ = await Assert.That(sample.FollowerBacklog.ContainsKey(sample.LeaderId)).IsFalse();
            var leader = await Assert.That(FindLeader(snapshot, sample)).IsNotNull();
            _ = await Assert.That(leader.LastObservedAtUtc).IsNotNull();

            // Each quorum read can see a different sampling window. Bracket the node read with the same group sample.
            var node = await cluster.GetNodeAsync(sample.LeaderId, token);
            if (IsTransient(node.Status))
                continue;

            _ = await Assert.That(node.Status).IsEqualTo(ReadStatus.Success);
            var member = await Assert.That(node.Member).IsNotNull();
            _ = await Assert.That(member.NodeId).IsEqualTo(sample.LeaderId);

            var direct = await cluster.GetGroupAsync(groupId, token);
            if (IsTransient(direct.Status))
                continue;

            _ = await Assert.That(direct.Status).IsEqualTo(ReadStatus.Success);
            var selected = await Assert.That(direct.Group).IsNotNull();
            _ = await Assert.That(selected.GroupId).IsEqualTo(groupId);
            if (!await MatchesSampleAsync(selected.Observation, sample))
                continue;

            _ = await Assert.That(member.LastObservedAtUtc).IsNotNull();
            _ = await Assert.That(member.LastObservedAtUtc).IsEqualTo(leader.LastObservedAtUtc);
            var page = await cluster.GetGroupsAsync(new PageQuery { Confirmed = true }, token);
            if (await CheckSampledPageAsync(page, groupId, sample))
                return;
        }
    }

    private static Member? FindLeader(ConfirmedSnapshot snapshot, GroupObservation sample)
    {
        foreach (var member in snapshot.Topology.Members)
        {
            if (string.Equals(member.NodeId, sample.LeaderId, StringComparison.Ordinal))
                return member;
        }

        return null;
    }

    private static async Task<bool> MatchesSampleAsync(GroupObservation? observed, GroupObservation sample)
    {
        if (observed == null)
            return false;

        _ = await Assert.That(observed.LeaderId).IsEqualTo(sample.LeaderId);
        _ = await Assert.That(observed.Term).IsEqualTo(sample.Term);
        return observed.ObservedAtUtc == sample.ObservedAtUtc;
    }

    private static async Task<bool> CheckSampledPageAsync(PageResult<ReplicaGroup> page, Guid groupId, GroupObservation sample)
    {
        if (IsTransient(page.Status))
            return false;

        _ = await Assert.That(page.Status).IsEqualTo(ReadStatus.Success);
        _ = await Assert.That(page.IsConfirmed).IsTrue();
        _ = await Assert.That(page.Items).IsNotNull();
        foreach (var item in page.Items!)
        {
            if (item.GroupId == groupId)
                return await MatchesSampleAsync(item.Observation, sample);
        }

        Assert.Fail("Sampled group missing from the catalog page.");
        return false;
    }

    private static async Task CheckPagesAsync(ISquirixClient client, CancellationToken token)
    {
        var cluster = client.Cluster;
        var first = await cluster.GetNodesAsync(new PageQuery { Confirmed = true, Limit = 1 }, token);
        _ = await Assert.That(first.IsConfirmed).IsTrue();
        _ = await Assert.That(first.Items!.Count).IsEqualTo(1);
        var next = await cluster.GetNodesAsync(first.Continuation!.ToQuery(), token);
        _ = await Assert.That(next.Items!.Count).IsEqualTo(1);
        _ = await Assert.That(next.Items[0].NodeId).IsNotEqualTo(first.Items[0].NodeId);
        var node = await cluster.GetNodeAsync(first.Items[0].NodeId, token);
        _ = await Assert.That(node.Member!.Incarnation).IsEqualTo(first.Items[0].Incarnation);
        var group = await cluster.GetMetadataGroupAsync(token);
        _ = await Assert.That(group.Group!.VoterIds.Length).IsEqualTo(3);
        var ranges = await cluster.GetRangesAsync(cancellationToken: token);
        _ = await Assert.That(ranges.Items!.Count).IsEqualTo(3);
    }

    private static async Task CheckCancellationAsync(ISquirixClient client, CancellationToken token)
    {
        var read = await client.Cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        using var stop = CancellationTokenSource.CreateLinkedTokenSource(token);
        var pending = DrainAsync(client, read.Snapshot!.EventCursor, stop.Token);
        await stop.CancelAsync();
        _ = await NodeAsyncAssert.ThrowsAnyAsync<OperationCanceledException>(pending, TimeSpan.FromSeconds(5), TimeProvider.System, token);
        var next = await client.Cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        _ = await Assert.That(next.IsSuccess).IsTrue();
    }

    private static async Task DrainAsync(ISquirixClient client, string cursor, CancellationToken token)
    {
        await foreach (var _ in client.Cluster.WatchAsync(cursor, token))
            token.ThrowIfCancellationRequested();
    }

    private static async Task CheckEvaluationAsync(ISquirixClient client, CancellationToken token)
    {
        var cluster = client.Cluster;
        var resume = await cluster.ResumeRebalancingAsync(token);
        _ = await Assert.That(resume.IsSuccess).IsTrue();
        var pause = await cluster.PauseRebalancingAsync(token);
        _ = await Assert.That(pause.IsSuccess).IsTrue();
        var snapshot = await cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        var result = await cluster.RebalanceAsync(token);
        var confirmed = await cluster.GetOperationAsync(result, token);
        _ = await Assert.That(confirmed.Operation!.OperationRef).IsEqualTo(result.OperationRef);
        var history = await cluster.GetOperationsAsync(new PageQuery { Confirmed = true, OperationKind = OperationKind.PlacementEvaluation, OperationId = result.RequestId }, token);
        _ = await Assert.That(history.Items![0].OperationRef).IsEqualTo(result.OperationRef);
        _ = await Assert.That(result.Operation!.IsTerminal).IsTrue();
        _ = await Assert.That(result.Operation.Kind).IsEqualTo(OperationKind.PlacementEvaluation);
        await foreach (var change in cluster.WatchAsync(snapshot.Snapshot!.EventCursor, token))
        {
            if (change.OperationId != result.Operation.OperationId)
                continue;

            _ = await Assert.That(change.OperationRef).IsEqualTo(result.Operation.OperationRef);
            var lookup = await cluster.GetOperationAsync(change.OperationRef!, token);
            var query = new OperationQuery { OperationRef = change.OperationRef! };
            var selected = await cluster.GetOperationAsync(query, token);
            _ = await Assert.That(lookup.IsConfirmed && selected.IsConfirmed).IsTrue();
            _ = await Assert.That(selected.Operation!.OperationRef).IsEqualTo(result.Operation.OperationRef);
            _ = await Assert.That(lookup.Operation!.TerminalRevision).IsEqualTo(result.Operation.TerminalRevision);
            return;
        }

        Assert.Fail("No retained operation reference was published.");
    }

    private static async Task CheckPolicyAsync(ISquirixClient client, CancellationToken token)
    {
        var cluster = client.Cluster;
        var snapshot = await cluster.GetConfirmedSnapshotAsync(cancellationToken: token);
        var cursor = snapshot.Snapshot!.EventCursor;
        var read = await cluster.GetPlacementAsync(token);
        var policy = read.Policy!;
        policy.IsPaused = !policy.IsPaused;
        var command = await cluster.SetPlacementPolicyAsync(policy, token);
        _ = await Assert.That(command.Code).IsEqualTo(CommandCode.Applied);
        await foreach (var change in cluster.WatchAsync(cursor, token))
        {
            if (change.Kind != EventKind.PolicyChanged)
                continue;

            _ = await Assert.That(change.CatalogRevision).IsEqualTo(command.ChangeRevision);
            return;
        }

        Assert.Fail("The watch ended before the committed policy change.");
    }
}
