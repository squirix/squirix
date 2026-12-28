using System;
using System.IO;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;
using Squirix.Server.Errors;

namespace Squirix.Server.Host;

/// <summary>One immutable operator file shared by the catalog voters.</summary>
/// <param name="ClusterId">Expected cluster.</param>
/// <param name="OperationId">Stable request ID.</param>
/// <param name="NodeId">Target node.</param>
/// <param name="Incarnation">Target volume identity.</param>
internal sealed record RemovalRequest(Guid ClusterId, Guid OperationId, string NodeId, Guid Incarnation)
{
    private const int MaximumBytes = 65536;
    private static readonly TimeSpan Interval = TimeSpan.FromSeconds(1);

    internal static async Task ReconcileAsync(SquirixServer server, string path)
    {
        var token = server.ApplicationStopping;
        try
        {
            using var timer = new PeriodicTimer(Interval, TimeProvider.System);
            while (!File.Exists(path))
                _ = await timer.WaitForNextTickAsync(token).ConfigureAwait(false);

            if (new FileInfo(path).Length is <= 0 or > MaximumBytes)
                throw new InvalidDataException("Invalid removal request length.");

            var bytes = await File.ReadAllBytesAsync(path, token).ConfigureAwait(false);
            var request = JsonSerializer.Deserialize(bytes, ExpansionJsonContext.Default.RemovalRequest);
            if (request == null || request.ClusterId == Guid.Empty || request.OperationId == Guid.Empty || request.Incarnation == Guid.Empty || string.IsNullOrWhiteSpace(request.NodeId))
                throw new InvalidDataException("Invalid removal identity.");
            await request.ObserveAsync(server, timer, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (token.IsCancellationRequested)
        {
            // Normal host shutdown.
        }
        catch (Exception error)
        {
            await Console.Error.WriteLineAsync($"Removal request stopped: {error}".AsMemory(), CancellationToken.None).ConfigureAwait(false);
        }
    }

    private async Task ObserveAsync(SquirixServer server, PeriodicTimer timer, CancellationToken token)
    {
        string? previous = null;
        do
        {
            var status = await SubmitAsync(server, token).ConfigureAwait(false);
            var progress = status == null
                ? "Waiting for catalog leader and quorum. Outcome unconfirmed."
                : $"{status.Stage} remaining={status.RemainingGroups} {status.Reason}";
            if (!string.Equals(previous, progress, StringComparison.Ordinal))
            {
                var message = $"Removal {OperationId:D} node={NodeId} incarnation={Incarnation:D} {progress} revision={status?.Revision}";
                await Console.Out.WriteLineAsync(message.AsMemory(), token).ConfigureAwait(false);
                previous = progress;
            }

            if (string.Equals(status?.Stage, "Removed", StringComparison.Ordinal) || string.Equals(status?.Stage, "Refused", StringComparison.Ordinal))
                return;
        }
        while (await timer.WaitForNextTickAsync(token).ConfigureAwait(false));
    }

    private async Task<SquirixNodeRemovalStatus?> SubmitAsync(SquirixServer server, CancellationToken token)
    {
        try
        {
            var request = new RemoveNodeRequest { ClusterId = ClusterId, OperationId = OperationId, NodeId = NodeId, Incarnation = Incarnation };
            var result = await server.Cluster.RemoveNodeAsync(request, token).ConfigureAwait(false);
            return result.Code == CommandCode.ClusterIdMismatch
                ? throw new InvalidDataException("Removal request targets a different cluster.")
                : result.RemovalStatus;
        }
        catch (InvalidOperationException) when (!token.IsCancellationRequested)
        {
            return null;
        }
        catch (SquirixException error) when (error.Code is SquirixErrorCode.CommitOutcomeUnknown or SquirixErrorCode.TooManyRequests)
        {
            return null;
        }
    }
}
