using System;
using System.IO;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;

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
    [JsonInclude]
    internal ReplicaReplacement? Replacement { get; init; }

    internal static async Task ReconcileAsync(SquirixServer server, string path)
    {
        var token = server.ApplicationStopping;
        try
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1), TimeProvider.System);
            while (!File.Exists(path))
                _ = await timer.WaitForNextTickAsync(token).ConfigureAwait(false);

            var request = await ReadAsync(path, token).ConfigureAwait(false);

            // The local request survives leadership changes and long transfers until the catalog accepts it.
            var attempts = 0;
            do
            {
                try
                {
                    if (await request.ApplyAsync(server, token).ConfigureAwait(false))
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

    private async Task<bool> ApplyAsync(SquirixServer server, CancellationToken token)
    {
        var host = await server.ReadPlacementHostAsync(Candidate, token).ConfigureAwait(false);
        if (host.ClusterId != ClusterId || host.Incarnation != Incarnation || host.AdmissionId != AdmissionId)
            throw new InvalidDataException("Expansion request does not match the admitted disk.");

        var policy = await server.ReadPlacementAsync(token).ConfigureAwait(false);
        ValidatePolicy(policy);
        ValidateBudget(host);
        if (policy.ExpansionTarget != null)
            return await ResumeAsync(server, policy, host, token).ConfigureAwait(false);

        if (!host.Enrolled)
        {
            SetBudget(host);
            if (!await server.TryEnrollPlacementHostAsync(host, token).ConfigureAwait(false))
                return false;
        }

        if (await server.DeclareGroupAsync(ClusterId, OperationId, Candidate, Voters, token).ConfigureAwait(false) is not { } target)
            return false;

        // Only opt a pristine catalog into split and transfer. Never undo a subsequent operator pause.
        if (policy.ObserveOnly)
        {
            policy.ObserveOnly = false;
            policy.Replica = Replacement != null;
            policy.Split = true;
            policy.Transfer = true;
            _ = await server.TryApplyPlacementAsync(policy, token).ConfigureAwait(false);
            return false;
        }

        if (!policy.Split || !policy.Transfer || (Replacement != null && !policy.Replica))
            throw new InvalidDataException("The current policy disables split or transfer.");
        var accepted = await server.TryExpandAsync(policy, target, token).ConfigureAwait(false);
        return accepted && Replacement == null;
    }

    private async Task<bool> ResumeAsync(SquirixServer server, SquirixPlacementPolicy policy, SquirixPlacementHost host, CancellationToken token)
    {
        if (policy.ExpansionOperation != OperationId ||
            await server.DeclareGroupAsync(ClusterId, OperationId, Candidate, Voters, token).ConfigureAwait(false) != policy.ExpansionTarget)
            throw new InvalidDataException("Another expansion owns this catalog.");
        if (Replacement == null)
            return true;
        var ready = policy.ExpansionCompleted && host.CatalogRevision == policy.CatalogRevision;
        return ready switch
        {
            false => false,
            _ when policy.ObserveOnly || !policy.Replica => throw new InvalidDataException("Replica changes are disabled."),
            _ => await server.TryAssignReplicaAsync(host, Replacement.OperationId, Replacement.GroupId, Replacement.ReplacedNodeId, token).ConfigureAwait(false),
        };
    }

    private void SetBudget(SquirixPlacementHost host)
    {
        host.Host = Host;
        host.Domain = Domain;
        host.ReplicaLimit = ReplicaLimit;
        host.LeaderLimit = LeaderLimit;
        Capacity.CopyTo(host.Capacity);
        Reserved.CopyTo(host.Reserved);
        PerReplica.CopyTo(host.PerReplica);
        host.DiskBytesPerSecond = DiskBytesPerSecond;
        host.ReservedDiskBytesPerSecond = ReservedDiskBytesPerSecond;
        host.ControlP99Ticks = ControlP99Ticks;
        host.ControlRequestsPerSecond = ControlRequestsPerSecond;
    }

    private void ValidateBudget(SquirixPlacementHost host)
    {
        if (host.Enrolled && (!string.Equals(host.Host, Host, StringComparison.Ordinal) || !string.Equals(host.Domain, Domain, StringComparison.Ordinal) ||
                              host.ReplicaLimit != ReplicaLimit || host.LeaderLimit != LeaderLimit || !Capacity.Matches(host.Capacity) || !Reserved.Matches(host.Reserved) ||
                              !PerReplica.Matches(host.PerReplica) || host.DiskBytesPerSecond != DiskBytesPerSecond ||
                              host.ReservedDiskBytesPerSecond != ReservedDiskBytesPerSecond || host.ControlP99Ticks != ControlP99Ticks ||
                              host.ControlRequestsPerSecond != ControlRequestsPerSecond))
            throw new InvalidDataException("The admitted disk has a different placement budget.");
    }

    private void ValidatePolicy(SquirixPlacementPolicy policy)
    {
        if (policy.ClusterId != ClusterId || policy.Paused || policy.ExpansionBlocked)
            throw new InvalidDataException("Foreign, paused or blocked expansion.");
        if (policy.ObserveOnly && policy.PolicyRevision != 1)
            throw new InvalidDataException("Expansion cannot override an edited observation policy.");
    }
}
