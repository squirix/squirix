using System;
using System.Collections.Generic;
using System.Collections.Immutable;
using System.IO;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;

namespace Squirix.Server.Host;

/// <summary>One local operator request. Publish the same immutable file atomically on the catalog voters.</summary>
/// <param name="ClusterId">Cluster receiving the request.</param>
/// <param name="OperationId">Stable expansion operation.</param>
/// <param name="AdmissionId">Admission assigned by the catalog.</param>
/// <param name="Incarnation">Disk incarnation of the candidate.</param>
/// <param name="Candidate">Node proposed as leader.</param>
/// <param name="Voters">Voters for the new group.</param>
/// <param name="Host">Physical host identifier.</param>
/// <param name="Domain">Failure domain.</param>
/// <param name="ReplicaLimit">Maximum resident replicas.</param>
/// <param name="LeaderLimit">Maximum hosted leaders.</param>
/// <param name="Capacity">Available resources.</param>
/// <param name="Reserved">Reserved resources.</param>
/// <param name="PerReplica">Cost of a replica.</param>
/// <param name="DiskBytesPerSecond">Disk throughput.</param>
/// <param name="ReservedDiskBytesPerSecond">Reserved disk throughput.</param>
/// <param name="ControlP99Ticks">Control latency in ticks.</param>
/// <param name="ControlRequestsPerSecond">Control request rate.</param>
internal sealed record ExpansionRequest(
    Guid ClusterId,
    Guid OperationId,
    Guid AdmissionId,
    Guid Incarnation,
    string Candidate,
    string[] Voters,
    string Host,
    string Domain,
    int ReplicaLimit,
    int LeaderLimit,
    Envelope Capacity,
    Envelope Reserved,
    Envelope PerReplica,
    long DiskBytesPerSecond,
    long ReservedDiskBytesPerSecond,
    long ControlP99Ticks,
    long ControlRequestsPerSecond)
{
    private static readonly TimeSpan RetryInterval = TimeSpan.FromSeconds(1);

    private enum Progress
    {
        Wait = 0,
        Advanced = 1,
        Complete = 2,
    }

    [JsonInclude]
    internal ReplicaReplacement? Replacement { get; init; }

    internal static async Task ReconcileAsync(SquirixServer server, string path)
    {
        var token = server.ApplicationStopping;
        try
        {
            using var timer = new PeriodicTimer(RetryInterval, TimeProvider.System);
            while (!File.Exists(path))
                _ = await timer.WaitForNextTickAsync(token).ConfigureAwait(false);

            var request = await ReadAsync(path, token).ConfigureAwait(false);

            // The local request survives leadership changes and long transfers until the catalog accepts it.
            var attempts = 0;
            do
            {
                try
                {
                    // Refresh all preconditions immediately after our own confirmed change. Only a new
                    // enrollment or policy revision can advance here. Unknown outcomes wait for reconciliation.
                    Progress progress;
                    do
                        progress = await request.ApplyAsync(server, token).ConfigureAwait(false);
                    while (progress == Progress.Advanced);

                    if (progress == Progress.Complete)
                        return;
                }
                catch (InvalidOperationException error) when (!token.IsCancellationRequested)
                {
                    if (attempts == 0)
                        await Console.Error.WriteLineAsync($"Waiting for catalog authority: {error.Message}".AsMemory(), token).ConfigureAwait(false);
                }

                attempts = (attempts + 1) % 30;
            }
            while (await timer.WaitForNextTickAsync(token).ConfigureAwait(false));
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Normal host shutdown ends reconciliation.
        }
        catch (Exception error)
        {
            // A rejected local request must never stop the data service.
            await ReportFailureAsync(error).ConfigureAwait(false);
        }
    }

    private static async Task<ExpansionRequest> ReadAsync(string path, CancellationToken token)
    {
        if (new FileInfo(path).Length is <= 0 or > 65536)
            throw new InvalidDataException("Invalid expansion file length.");
        var bytes = await File.ReadAllBytesAsync(path, token).ConfigureAwait(false);
        var request = JsonSerializer.Deserialize(bytes, ExpansionJsonContext.Default.ExpansionRequest);
        if (request == null || request.ClusterId == Guid.Empty || request.OperationId == Guid.Empty || request.AdmissionId == Guid.Empty || request.Incarnation == Guid.Empty ||
            string.IsNullOrWhiteSpace(request.Candidate) || string.IsNullOrWhiteSpace(request.Host) || string.IsNullOrWhiteSpace(request.Domain) || request.Capacity == null ||
            request.Reserved == null || request.PerReplica == null || request.Voters is not { Length: >= 3 and <= 5 } || Array.IndexOf(request.Voters, request.Candidate) < 0)
            throw new InvalidDataException("Missing expansion identity, membership or capacity.");

        var invalidReplacement = request.Replacement is { } replacement && (replacement.GroupId == Guid.Empty || replacement.OperationId == Guid.Empty ||
                                                                            replacement.OperationId == request.OperationId ||
                                                                            string.IsNullOrWhiteSpace(replacement.ReplacedNodeId) || string.Equals(
                                                                                replacement.ReplacedNodeId,
                                                                                request.Candidate,
                                                                                StringComparison.Ordinal));
        return invalidReplacement ? throw new InvalidDataException("Invalid follow-up replica replacement.") : request;
    }

    private static Task ReportFailureAsync(Exception error) => Console.Error.WriteLineAsync($"Expansion request stopped: {error.Message}".AsMemory(), CancellationToken.None);

    private async Task<Progress> ApplyAsync(SquirixServer server, CancellationToken token)
    {
        var cluster = server.Cluster;
        var enrollment = await cluster.GetNodeLimitsAsync(Candidate, token).ConfigureAwait(false);
        if (!enrollment.IsSuccess)
            return Progress.Wait;

        var host = enrollment.Limits;
        if (host.ClusterId != ClusterId || host.Incarnation != Incarnation || host.AdmissionId != AdmissionId)
            throw new InvalidDataException("Expansion request does not match the admitted disk.");

        var read = await cluster.GetPlacementAsync(token).ConfigureAwait(false);
        return read.IsSuccess ? await ApplyPolicyAsync(cluster, host, read.Policy, token).ConfigureAwait(false) : Progress.Wait;
    }

    private async Task<Progress> ApplyPolicyAsync(Cluster cluster, NodeLimits host, PlacementPolicy policy, CancellationToken token)
    {
        ValidatePolicy(policy);
        ValidateBudget(host);
        if (host.CatalogRevision != policy.CatalogRevision)
            return Progress.Wait;

        if (!host.IsEnrolled && policy.ExpansionTarget == null)
        {
            var enrolled = await cluster.EnrollNodeAsync(Enrollment(host), token).ConfigureAwait(false);
            return enrolled.Code == CommandCode.Applied ? Progress.Advanced : Progress.Wait;
        }

        var members = await MembersAsync(cluster, policy.CatalogRevision, token).ConfigureAwait(false);
        if (members == null || Declaration(members) is not { } declaration)
            return Progress.Wait;

        var group = await cluster.CreateGroupAsync(declaration, token).ConfigureAwait(false);
        if (group.Operation?.GroupId is not { } target || !group.IsSuccess)
            return Progress.Wait;

        var next = policy.ExpansionTarget != null
            ? ResumeAsync(cluster, policy, members, target, token)
            : StartExpansionAsync(cluster, policy, target, token);
        return await next.ConfigureAwait(false);
    }

    private async Task<Progress> StartExpansionAsync(Cluster cluster, PlacementPolicy policy, Guid target, CancellationToken token)
    {
        // Only opt a pristine catalog into split and transfer. Never undo a subsequent operator pause.
        if (policy.IsObserveOnly)
        {
            policy.IsObserveOnly = false;
            policy.AllowsReplicaMoves = Replacement != null;
            policy.AllowsRangeSplits = true;
            policy.AllowsRangeTransfers = true;
            var updated = await cluster.SetPlacementPolicyAsync(policy, token).ConfigureAwait(false);
            return updated.Code == CommandCode.Applied ? Progress.Advanced : Progress.Wait;
        }

        if (!policy.AllowsRangeSplits || !policy.AllowsRangeTransfers || (Replacement != null && !policy.AllowsReplicaMoves))
            throw new InvalidDataException("The current policy disables split or transfer.");
        var expand = new ExpandRequest
        {
            ClusterId = ClusterId,
            ExpectedCatalogRevision = policy.CatalogRevision,
            ExpectedPolicyRevision = policy.PolicyRevision,
            TargetGroupId = target,
        };
        var accepted = await cluster.ExpandAsync(expand, token).ConfigureAwait(false);
        return accepted.IsSuccess && Replacement == null ? Progress.Complete : Progress.Wait;
    }

    private CreateGroupRequest? Declaration(Dictionary<string, NodeReference> members)
    {
        var voters = ImmutableArray.CreateBuilder<NodeReference>(Voters.Length);
        foreach (var voter in Voters)
        {
            if (!members.TryGetValue(voter, out var member))
                return null;
            voters.Add(member);
        }

        return new CreateGroupRequest
        {
            ClusterId = ClusterId,
            OperationId = OperationId,
            PreferredLeaderId = Candidate,
            Voters = voters.MoveToImmutable(),
        };
    }

    private async Task<Dictionary<string, NodeReference>?> MembersAsync(Cluster cluster, ulong revision, CancellationToken token)
    {
        var members = new Dictionary<string, NodeReference>(StringComparer.Ordinal);
        ContinuationToken? cursor = null;
        do
        {
            var query = new PageQuery { ExpectedClusterId = ClusterId, ExpectedCatalogRevision = revision, Confirmed = true, Continuation = cursor };
            var page = await cluster.GetNodesAsync(query, token).ConfigureAwait(false);
            if (!page.IsSuccess)
                return null;

            for (var i = 0; i < page.Items.Count; i++)
            {
                var member = page.Items[i];
                members.Add(member.NodeId, new NodeReference { NodeId = member.NodeId, Incarnation = member.Incarnation });
            }

            cursor = page.Continuation;
        }
        while (cursor != null);

        return members;
    }

    private async Task<Progress> ResumeAsync(Cluster cluster, PlacementPolicy policy, Dictionary<string, NodeReference> members, Guid target, CancellationToken token)
    {
        if (target != policy.ExpansionTarget)
            throw new InvalidDataException("Another expansion owns this catalog.");
        if (Replacement == null)
            return Progress.Complete;
        if (!policy.ExpansionCompleted)
            return Progress.Wait;
        if (policy.IsObserveOnly || !policy.AllowsReplicaMoves)
            throw new InvalidDataException("Replica changes are disabled.");
        if (!members.TryGetValue(Replacement.ReplacedNodeId, out var replaced))
            return Progress.Wait;

        var move = new MoveReplicaRequest
        {
            ClusterId = ClusterId,
            OperationId = Replacement.OperationId,
            ExpectedCatalogRevision = policy.CatalogRevision,
            GroupId = Replacement.GroupId,
            AdmissionId = AdmissionId,
            Target = new NodeReference { NodeId = Candidate, Incarnation = Incarnation },
            ReplacedVoter = replaced,
        };
        var result = await cluster.MoveReplicaAsync(move, token).ConfigureAwait(false);
        return result.IsSuccess ? Progress.Complete : Progress.Wait;
    }

    private EnrollNodeRequest Enrollment(NodeLimits host) => new()
    {
        ClusterId = ClusterId,
        ExpectedCatalogRevision = host.CatalogRevision,
        NodeId = Candidate,
        Incarnation = Incarnation,
        AdmissionId = AdmissionId,
        HostId = Host,
        FailureDomain = Domain,
        MaxReplicas = ReplicaLimit,
        MaxPreferredLeaders = LeaderLimit,
        Capacity = Capacity.ToBudget(),
        ReservedResources = Reserved.ToBudget(),
        ReplicaDemand = PerReplica.ToBudget(),
        ForegroundBudget = new ForegroundBudget
        {
            BaselineP99LatencyTicks = ControlP99Ticks,
            BaselineRequestsPerSecond = ControlRequestsPerSecond,
            DiskWriteBytesPerSecond = DiskBytesPerSecond,
            ReservedDiskWriteBytesPerSecond = ReservedDiskBytesPerSecond,
        },
    };

    private void ValidateBudget(NodeLimits host)
    {
        if (host.IsEnrolled && (!string.Equals(host.HostId, Host, StringComparison.Ordinal) || !string.Equals(host.FailureDomain, Domain, StringComparison.Ordinal) ||
                              host.MaxReplicas != ReplicaLimit || host.MaxPreferredLeaders != LeaderLimit || !Capacity.Matches(host.Capacity) || !Reserved.Matches(host.ReservedResources) ||
                              !PerReplica.Matches(host.ReplicaDemand) || host.DiskWriteBytesPerSecond != DiskBytesPerSecond ||
                              host.ReservedDiskWriteBytesPerSecond != ReservedDiskBytesPerSecond || host.BaselineP99LatencyTicks != ControlP99Ticks ||
                              host.BaselineRequestsPerSecond != ControlRequestsPerSecond))
            throw new InvalidDataException("The admitted disk has a different placement budget.");
    }

    private void ValidatePolicy(PlacementPolicy policy)
    {
        if (policy.ExpansionTarget != null && policy.ExpansionOperation != OperationId)
            throw new InvalidDataException("Another expansion owns this catalog.");
        if (policy.ClusterId != ClusterId || policy.IsPaused || policy.ExpansionBlocked)
            throw new InvalidDataException("Foreign, paused or blocked expansion.");
        if (policy.IsObserveOnly && policy.PolicyRevision != 1)
            throw new InvalidDataException("Expansion cannot override an edited observation policy.");
    }
}
