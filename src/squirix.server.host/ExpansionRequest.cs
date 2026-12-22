using System;
using System.IO;
using System.Text.Json;
using System.Text.Json.Serialization;
using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Host;

/// <summary>One local operator request. Publish the same immutable file atomically on the catalog voters.</summary>
internal sealed record ExpansionRequest(
    Guid ClusterId, Guid OperationId, Guid AdmissionId, Guid Incarnation, string Candidate, string[] Voters,
    string Host, string Domain, int ReplicaLimit, int LeaderLimit, Envelope Capacity, Envelope Reserved, Envelope PerReplica,
    long DiskBytesPerSecond, long ReservedDiskBytesPerSecond, long ControlP99Ticks, long ControlRequestsPerSecond)
{
    public ReplicaReplacement? Replacement { get; init; }

    internal static async Task ReconcileAsync(SquirixServer server, string path)
    {
        var token = server.ApplicationStopping;
        try
        {
            using var timer = new PeriodicTimer(TimeSpan.FromSeconds(1), TimeProvider.System);
            while (!File.Exists(path))
                _ = await timer.WaitForNextTickAsync(token).ConfigureAwait(false);

            if (new FileInfo(path).Length is <= 0 or > 65536)
                throw new InvalidDataException("Invalid expansion file length.");
            var bytes = await File.ReadAllBytesAsync(path, token).ConfigureAwait(false);
            var request = JsonSerializer.Deserialize(bytes, ExpansionJsonContext.Default.ExpansionRequest);
            if (request == null || request.ClusterId == Guid.Empty || request.OperationId == Guid.Empty ||
                request.AdmissionId == Guid.Empty || request.Incarnation == Guid.Empty ||
                string.IsNullOrWhiteSpace(request.Candidate) || string.IsNullOrWhiteSpace(request.Host) ||
                string.IsNullOrWhiteSpace(request.Domain) || request.Capacity == null || request.Reserved == null ||
                request.PerReplica == null || request.Voters is not { Length: >= 3 and <= 5 } ||
                Array.IndexOf(request.Voters, request.Candidate) < 0)
                throw new InvalidDataException("Missing expansion identity, membership or capacity.");

            if (request.Replacement is { } replacement && (replacement.GroupId == Guid.Empty ||
                replacement.OperationId == Guid.Empty || replacement.OperationId == request.OperationId ||
                string.IsNullOrWhiteSpace(replacement.ReplacedNodeId) || replacement.ReplacedNodeId == request.Candidate))
                throw new InvalidDataException("Invalid follow-up replica replacement.");

            // The local request survives leadership changes and long transfers until the catalog accepts it.
            int attempts = 0;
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
                        await Console.Error.WriteLineAsync($"Waiting for catalog authority: {error.Message}").ConfigureAwait(false);
                }

                attempts = (attempts + 1) % 30;
            }
            while (await timer.WaitForNextTickAsync(token).ConfigureAwait(false));
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
        }
        catch (Exception error)
        {
            // A rejected local request must never stop the data service.
            await Console.Error.WriteLineAsync($"Expansion request stopped: {error.Message}").ConfigureAwait(false);
        }
    }

    private async Task<bool> ApplyAsync(SquirixServer server, CancellationToken token)
    {
        var host = await server.ReadPlacementHostAsync(Candidate, token).ConfigureAwait(false);
        if (host.ClusterId != ClusterId || host.Incarnation != Incarnation || host.AdmissionId != AdmissionId)
            throw new InvalidDataException("Expansion request does not match the admitted disk.");

        var policy = await server.ReadPlacementAsync(token).ConfigureAwait(false);
        if (policy.ClusterId != ClusterId || policy.Paused || policy.ExpansionBlocked)
            throw new InvalidDataException("Foreign, paused or blocked expansion.");
        if (policy.ObserveOnly && policy.PolicyRevision != 1)
            throw new InvalidDataException("Expansion cannot override an edited observation policy.");

        if (host.Enrolled && (host.Host != Host || host.Domain != Domain || host.ReplicaLimit != ReplicaLimit ||
            host.LeaderLimit != LeaderLimit || !Capacity.Matches(host.Capacity) || !Reserved.Matches(host.Reserved) ||
            !PerReplica.Matches(host.PerReplica) || host.DiskBytesPerSecond != DiskBytesPerSecond ||
            host.ReservedDiskBytesPerSecond != ReservedDiskBytesPerSecond || host.ControlP99Ticks != ControlP99Ticks ||
            host.ControlRequestsPerSecond != ControlRequestsPerSecond))
            throw new InvalidDataException("The admitted disk has a different placement budget.");

        if (policy.ExpansionTarget != null)
        {
            if (policy.ExpansionOperation != OperationId ||
                await server.TryDeclareGroupAsync(ClusterId, OperationId, Candidate, Voters, token).ConfigureAwait(false) != policy.ExpansionTarget)
                throw new InvalidDataException("Another expansion owns this catalog.");
            if (Replacement == null)
                return true;
            if (!policy.ExpansionCompleted || host.CatalogRevision != policy.CatalogRevision)
                return false;
            if (policy.ObserveOnly || !policy.Replica)
                throw new InvalidDataException("Replica changes are disabled.");
            return await server.TryAssignReplicaAsync(host, Replacement.OperationId, Replacement.GroupId,
                Replacement.ReplacedNodeId, token).ConfigureAwait(false);
        }

        if (!host.Enrolled)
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
            if (!await server.TryEnrollPlacementHostAsync(host, token).ConfigureAwait(false))
                return false;
        }

        if (await server.TryDeclareGroupAsync(ClusterId, OperationId, Candidate, Voters, token).ConfigureAwait(false) is not { } target)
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
}

internal sealed record ReplicaReplacement(Guid OperationId, Guid GroupId, string ReplacedNodeId);

internal sealed record Envelope(long Memory, long Disk, long Cpu, long Network, long Flush)
{
    internal bool Matches(SquirixPlacementResources resources) =>
        Memory == resources.MemoryBytes && Disk == resources.DiskBytes && Cpu == resources.CpuTicksPerSecond &&
        Network == resources.NetworkBytesPerSecond && Flush == resources.FlushTicks;

    internal void CopyTo(SquirixPlacementResources resources)
    {
        resources.MemoryBytes = Memory;
        resources.DiskBytes = Disk;
        resources.CpuTicksPerSecond = Cpu;
        resources.NetworkBytesPerSecond = Network;
        resources.FlushTicks = Flush;
    }
}

[JsonSerializable(typeof(ExpansionRequest))]
[JsonSourceGenerationOptions(AllowDuplicateProperties = false, UnmappedMemberHandling = JsonUnmappedMemberHandling.Disallow, RespectRequiredConstructorParameters = true, RespectNullableAnnotations = true)]
internal sealed partial class ExpansionJsonContext : JsonSerializerContext;
