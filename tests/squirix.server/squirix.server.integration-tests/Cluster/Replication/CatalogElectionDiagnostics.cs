using System;
using System.Collections.Generic;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.TestKit;

namespace Squirix.Server.IntegrationTests.Cluster.Replication;

/// <summary>Collects per-node election and durable progress only after a failed cluster assertion.</summary>
internal static class CatalogElectionDiagnostics
{
    internal static async Task WaitForInitialRangesAsync(
        (ServerApplication App, Uri Address)[] hosts, CatalogHostState catalog, CancellationToken token)
    {
        try
        {
            await catalog.WaitUntilAsync(static host => host.Current?.Ranges is { Revision: > 0 }, token);
        }
        catch (TimeoutException error)
        {
            var details = await DescribeAsync(hosts, CatalogLogCommand.GroupId, null, token);
            throw new TimeoutException($"Initial range map missing on {catalog.LocalNodeId}. {details}", error);
        }
    }

    internal static async Task<string> DescribeAsync(
        (ServerApplication App, Uri Address)[] hosts, string group, ServerApplication? removed, CancellationToken token)
    {
        var details = new List<string>();
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(TimeSpan.FromSeconds(1));
        foreach (var (app, address) in hosts)
        {
            if (app == removed)
                continue;

            try
            {
                var catalog = app.Services.Require<CatalogHostState>();
                var registry = app.Services.Require<ReplicaGroupRegistry>();
                var view = catalog.Current;
                var node = $"{catalog.LocalNodeId}@{address} revision={view?.Revision} ranges={view?.Ranges?.Revision}";
                if (!registry.TryGetState(group, out var election) || !registry.TryGetLog(group, out var log))
                {
                    details.Add($"{node} group not open");
                    continue;
                }

                var (role, authority, contact, observed) = election.ObserveStatus();
                var route = election.ReadRoute();
                var status = await log.GetStatusAsync(limit.Token);
                details.Add($"{node} role={role} term={route.Term} observed={observed} leader={route.Known.NodeId} authority={authority} contact={contact} " +
                    $"logTerm={status.CurrentTerm} vote={status.VotedFor} tail={status.LastLogIndex}/{status.LastLogTerm} commit={status.CommitIndex} applied={status.LastAppliedIndex} readiness={status.Readiness} member={status.MemberState}");
            }
            catch (Exception ex) when (ex is InvalidOperationException or OperationCanceledException or IOException)
            {
                details.Add($"{address} status unavailable: {ex.Message}");
            }
        }

        return $"group={group} {string.Join(" | ", details)}";
    }
}
