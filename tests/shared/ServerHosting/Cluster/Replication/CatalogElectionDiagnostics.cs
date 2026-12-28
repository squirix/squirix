using System;
using System.Collections.Generic;
using System.Diagnostics;
using System.IO;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.ClusterRuntime.Dynamic;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Composition;
using Squirix.Server.Node.Hosting;
using Squirix.Server.Storage.Replication;
using Squirix.Server.TestKit;

namespace Squirix.Testing.ServerHosting.Cluster.Replication;

/// <summary>Collects per-node election and durable progress only after a failed cluster assertion.</summary>
internal static class CatalogElectionDiagnostics
{
    private static readonly TimeSpan DiagnosticBudget = TimeSpan.FromSeconds(1);

    internal static Task<string> DescribeAsync((ServerApplication App, Uri Address)[] hosts, string group, ServerApplication? removed, CancellationToken token)
    {
        var active = new List<(IServiceProvider, Uri)>();
        foreach (var (app, address) in hosts)
        {
            if (app != removed)
                active.Add((app.Services, address));
        }

        return DescribeServicesAsync(active, group, token);
    }

    internal static async Task<string> DescribeServicesAsync(IEnumerable<(IServiceProvider Services, Uri Address)> hosts, string group, CancellationToken token)
    {
        var details = new List<string>();
        using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
        limit.CancelAfter(DiagnosticBudget);
        foreach (var (services, address) in hosts)
        {
            try
            {
                var catalog = services.Require<CatalogHostState>();
                var registry = services.Require<ReplicaGroupRegistry>();
                var view = catalog.Current;
                var node = $"{catalog.LocalNodeId}@{address} revision={view?.Revision} ranges={view?.Ranges?.Revision}";
                if (services.Find<PeerExchangeHistory>() is { } history)
                    details.Add($"{catalog.LocalNodeId} {history.Describe()}");
                if (!registry.TryGetState(group, out var election) || !registry.TryGetLog(group, out var log))
                {
                    details.Add($"{node} group not open");
                    continue;
                }

                var (role, authority, contact, observed) = election.ObserveStatus();
                var route = election.ReadRoute();
                var status = await log.GetStatusAsync(limit.Token);
                details.Add(
                    $"{node} role={role} term={route.Term} observed={observed} leader={route.Known.NodeId} authority={authority} contact={contact} driven={election.IsElectionDriven} apply={election.ApplyBlock.Denial()} " +
                    $"logTerm={status.CurrentTerm} vote={status.VotedFor} tail={status.LastLogIndex}/{status.LastLogTerm} commit={status.CommitIndex} applied={status.LastAppliedIndex} readiness={status.Readiness} member={status.MemberState}");
            }
            catch (Exception ex) when (ex is InvalidOperationException or OperationCanceledException or IOException)
            {
                details.Add($"{address} status unavailable: {ex.Message}");
            }
        }

        return $"group={group} {string.Join(" | ", details)}";
    }

    internal static string ProofStatus(CatalogGroupPlan plan, in FollowerLogStatus status, ulong committedTerm)
    {
        if (!string.Equals(status.GroupId, plan.StorageId, StringComparison.Ordinal))
            return "wrong-log";
        if (status.CurrentTerm < 2)
            return "awaiting-election";
        if (status.MemberState != GroupMemberState.Complete || status.Readiness != FollowerLogReadiness.Ready)
            return "log-not-ready";
        if (status.VotingConfiguration is not { } config)
            return "no-configuration";
        if (config.Index > status.CommitIndex)
            return "configuration-uncommitted";
        var matches = !config.IsJoint && config.Members.AsSpan().SequenceEqual(plan.Voters.AsSpan()) && config.Voting == ReplicaVotingConfiguration.Stable(plan.Voters.Length);
        var progress = committedTerm == status.CurrentTerm ? "proof-not-recorded" : "no-current-term-commit";
        return matches ? progress : "configuration-mismatch";
    }

    internal static async Task WaitForInitialRangesAsync((ServerApplication App, Uri Address)[] hosts, CatalogHostState catalog, CancellationToken token)
    {
        var started = Stopwatch.GetTimestamp();
        var timeline = new List<string>();
        var previous = started;
        var longestGapMs = 0d;
        var observations = 0;
        ulong? revision = null;
        try
        {
            await catalog.WaitUntilAsync(
                host =>
                {
                    var now = Stopwatch.GetTimestamp();
                    var gap = Stopwatch.GetElapsedTime(previous, now);
                    previous = now;
                    observations++;
                    longestGapMs = Math.Max(longestGapMs, gap.TotalMilliseconds);
                    var view = host.Current;
                    if (view?.Revision == revision)
                        return view?.Ranges is { Revision: > 0 };
                    revision = view?.Revision;
                    var proofs = 0;
                    if (view?.Groups is { } groups)
                    {
                        foreach (var group in groups.Placements)
                        {
                            if (group.Proof != null)
                                proofs++;
                        }
                    }

                    timeline.Add($"{Stopwatch.GetElapsedTime(started).TotalMilliseconds:F0}ms:rev={revision},groups={view?.Groups?.Placements.Length},proofs={proofs}");

                    return view?.Ranges is { Revision: > 0 };
                },
                token);
        }
        catch (TimeoutException error)
        {
            timeline.Add($"polls={observations},maxGapMs={longestGapMs:F0},finalGapMs={Stopwatch.GetElapsedTime(previous).TotalMilliseconds:F0}");
            using var limit = CancellationTokenSource.CreateLinkedTokenSource(token);
            limit.CancelAfter(DiagnosticBudget);
            var bootstrap = await DescribeBootstrapAsync(hosts, catalog, limit.Token);
            var details = await DescribeAsync(hosts, CatalogLogCommand.GroupId, null, limit.Token);
            throw new TimeoutException($"Initial range map missing on {catalog.LocalNodeId}. Timeline [{string.Join(" | ", timeline)}] {bootstrap} {details}", error);
        }
    }

    private static async Task<string> DescribeBootstrapAsync((ServerApplication App, Uri Address)[] hosts, CatalogHostState waiting, CancellationToken token)
    {
        try
        {
            foreach (var (app, _) in hosts)
            {
                if (app == null)
                    continue;
                var registry = app.Services.Require<ReplicaGroupRegistry>();
                if (registry.TryGetState(CatalogLogCommand.GroupId, out var election) && election.ObserveStatus().HasAuthority)
                    return await DescribeFoundersAsync(app.Services.Require<CatalogHostState>(), hosts, true, token);
            }

            foreach (var (app, _) in hosts)
            {
                if (app != null && ReferenceEquals(waiting, app.Services.Require<CatalogHostState>()))
                    return await DescribeFoundersAsync(waiting, hosts, false, token);
            }

            return "bootstrap: no catalog host";
        }
        catch (Exception ex) when (ex is InvalidOperationException or IOException or InvalidDataException or OperationCanceledException)
        {
            return $"bootstrap unavailable: {ex.Message}";
        }
    }

    private static async Task<string> DescribeFoundersAsync(CatalogHostState catalog, (ServerApplication App, Uri Address)[] hosts, bool authorized, CancellationToken token)
    {
        var view = catalog.Current;
        var plans = RangeGroupAdmission.Initial(catalog.Manifest);
        var groups = new List<string>(plans.Length);
        var proven = 0;
        foreach (var plan in plans)
        {
            var placement = view?.Groups?.FindPlacement(plan.GroupId);
            var label = $"{groups.Count}:{plan.StorageId}";
            if (placement == null)
            {
                groups.Add($"{label} undeclared");
            }
            else if (placement.Proof is { } proof)
            {
                proven++;
                groups.Add($"{label} proven={proof.CommitIndex}/{proof.Term}");
            }
            else
            {
                var voters = new List<string>();
                foreach (var (app, _) in hosts)
                {
                    if (app == null)
                        continue;

                    var node = app.Services.Require<CatalogHostState>().LocalNodeId;
                    var registry = app.Services.Require<ReplicaGroupRegistry>();
                    voters.Add($"{node}: {await DescribePendingAsync(registry, plan, token)}");
                }

                groups.Add($"{label} preferred={plan.PreferredLeader} [{string.Join(" | ", voters)}]");
            }
        }

        var stage = view?.Ranges is { Revision: > 0 } ? "published" : "awaiting-publication";
        return $"bootstrap {stage} node={catalog.LocalNodeId} authority={authorized} revision={view?.Revision} proofs={proven}/{plans.Length} [{string.Join(" | ", groups)}]";
    }

    private static async Task<string> DescribePendingAsync(ReplicaGroupRegistry registry, CatalogGroupPlan plan, CancellationToken token)
    {
        try
        {
            if (!registry.TryGetLog(plan.StorageId, out var log))
                return "log-not-open";

            var status = await log.GetStatusAsync(token);
            var term = status.CommitIndex == 0 ? 0UL : await log.GetTermAtAsync(status.CommitIndex, token);
            var route = registry.TryGetState(plan.StorageId, out var election)
                ? $"role={election.ObserveStatus().Role} leader={election.ReadRoute().Known.NodeId}"
                : "election-not-open";
            return
                $"{ProofStatus(plan, in status, term)} {route} term={status.CurrentTerm} tail={status.LastLogIndex} commit={status.CommitIndex}/{term} applied={status.LastAppliedIndex} " +
                $"config={status.VotingConfiguration?.Index} member={status.MemberState} readiness={status.Readiness}";
        }
        catch (Exception ex) when (ex is InvalidOperationException or IOException or InvalidDataException or OperationCanceledException or ArgumentOutOfRangeException)
        {
            return $"status-unavailable={ex.GetType().Name}";
        }
    }
}
