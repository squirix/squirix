using System;
using System.Runtime.CompilerServices;
using System.Security.Claims;
using System.Text.Json;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Adapters.Requests;
using Squirix.Server.Clustering;
using Squirix.Server.Composition;
using Squirix.Server.Logging;
using Squirix.Server.Networking.Binary;
using Squirix.Server.Node.Services;
using Squirix.Server.Utils;

namespace Squirix.Server.Node.Hosting;

internal sealed class ClusterAdministration
{
    private static readonly LogEvent Audit = new(3081, "ClusterAdministration", "Cluster request by {Subject} for {Method} on connection {Connection}");
    private static readonly LogEvent Decision = new(3082, "ClusterDecision", "Cluster command by {Subject} for {Method} on {ClusterId} produced {Code} at {Revision} with operation {OperationRef}");
    private readonly Cluster _cluster;
    private readonly IServerLogger _logger;

    internal ClusterAdministration(IServiceProvider services, CancellationToken stopping)
    {
        _logger = services.Require<IServerLoggerFactory>().CreateLogger<ClusterAdministration>();
        _cluster = new Cluster(FindWorker(services), stopping);
    }

    internal async ValueTask<BinaryResponse> ExecuteAsync(BinaryOperation operation, ReadOnlyMemory<byte> body, SessionConnection connection, CancellationToken token)
    {
        var user = connection.Identity?.ClonePrincipal();
        var subject = user?.FindFirst(ClaimTypes.NameIdentifier)?.Value;
        if (user?.Identity?.IsAuthenticated != true || !ValidSubject(subject) ||
            (!user.IsInRole("squirix.cluster.manage") && (operation == BinaryOperation.ClusterCommand || !user.IsInRole("squirix.cluster.read"))))
            return new BinaryResponse(FrameStatus.PermissionDenied);

        if (body.Length > 64 * 1024)
            return new BinaryResponse(FrameStatus.ResourceExhausted);

        var request = AdministrationRequest.Parser.ParseBorrowed(body);
        var method = Unsafe.BitCast<uint, ClusterMethod>(request.Method);
        if (request.Version != 1 || ClusterPayload.Operation(method) != operation)
            return new BinaryResponse(FrameStatus.InvalidArgument);

        try
        {
            Audit.Write(_logger, ServerLogLevel.Information, null, (subject, method, connection.ConnectionId));
            return operation == BinaryOperation.ClusterCommand
                ? await CommandAsync(method, request.Payload, subject, token).ConfigureAwait(false)
                : await ReadAsync(method, request.Payload, token).ConfigureAwait(false);
        }
        catch (Exception error) when (error is JsonException or ArgumentException)
        {
            return new BinaryResponse(FrameStatus.InvalidArgument);
        }
    }

    private static bool ValidSubject([System.Diagnostics.CodeAnalysis.NotNullWhen(true)] string? subject)
    {
        if (string.IsNullOrWhiteSpace(subject) || subject.Length > 256)
            return false;

        foreach (var character in subject)
        {
            if (char.IsControl(character))
                return false;
        }

        return true;
    }

    private static RangePlacementWorker? FindWorker(IServiceProvider services)
    {
        foreach (var service in services.All<INodeService>())
        {
            if (service is RangePlacementWorker worker)
                return worker;
        }

        return null;
    }

    private static T Decode<T>(ReadOnlyMemory<byte> payload)
        where T : class
    {
        var request = JsonSerializer.Deserialize(payload.Span, ClusterPayload.Type<T>());
        return request ?? ThrowHelper.Throw<T>(new JsonException());
    }

    private static Guid? Expected(ReadOnlyMemory<byte> payload) => JsonSerializer.Deserialize(payload.Span, ClusterPayload.Type<Guid?>());

    private static BinaryResponse Reply<T>(T result)
    {
        var bytes = JsonSerializer.SerializeToUtf8Bytes(result, ClusterPayload.Type<T>());
        return bytes.Length > ClusterPayload.ResultLimit
            ? new BinaryResponse(FrameStatus.ResourceExhausted)
            : new BinaryResponse(FrameStatus.Ok, new AdministrationResponse { Version = 1, Payload = bytes });
    }

    private async ValueTask<BinaryResponse> CommandAsync(ClusterMethod method, ReadOnlyMemory<byte> payload, string subject, CancellationToken token)
    {
        var result = method switch
        {
            ClusterMethod.RemoveNode => await _cluster.SubmitRemoveNodeAsync(Decode<RemoveNodeRequest>(payload), token).ConfigureAwait(false),
            ClusterMethod.SetPlacementPolicy => await _cluster.SetPlacementPolicyAsync(Decode<SetPlacementPolicyRequest>(payload), token).ConfigureAwait(false),
            ClusterMethod.PauseRebalancing => await _cluster.PauseRebalancingAsync(Decode<PlacementRevision>(payload), token).ConfigureAwait(false),
            ClusterMethod.ResumeRebalancing => await _cluster.ResumeRebalancingAsync(Decode<PlacementRevision>(payload), token).ConfigureAwait(false),
            ClusterMethod.SetNodeLimits => await _cluster.UpdateBudgetAsync(Decode<EnrollNodeRequest>(payload), token).ConfigureAwait(false),
            ClusterMethod.EnrollNode => await _cluster.EnrollNodeAsync(Decode<EnrollNodeRequest>(payload), token).ConfigureAwait(false),
            ClusterMethod.Rebalance => await _cluster.SubmitRebalanceAsync(Decode<RebalanceRequest>(payload), token).ConfigureAwait(false),
            ClusterMethod.CreateGroup => await _cluster.SubmitCreateGroupAsync(Decode<CreateGroupRequest>(payload), token).ConfigureAwait(false),
            ClusterMethod.MoveReplica => await _cluster.SubmitMoveReplicaAsync(Decode<MoveReplicaRequest>(payload), token).ConfigureAwait(false),
            ClusterMethod.Expand => await _cluster.SubmitExpandAsync(Decode<ExpandRequest>(payload), token).ConfigureAwait(false),
            ClusterMethod.TransferLeadership => await _cluster.SubmitTransferLeadershipAsync(Decode<TransferLeadershipRequest>(payload), token).ConfigureAwait(false),
            _ => throw new JsonException(),
        };
        Decision.Write(_logger, ServerLogLevel.Information, null, (subject, method, result.ClusterId, result.Code, result.CatalogRevision, result.Operation?.OperationRef));
        return Reply(result);
    }

    private async ValueTask<BinaryResponse> ReadAsync(ClusterMethod method, ReadOnlyMemory<byte> payload, CancellationToken token) => method switch
    {
        ClusterMethod.GetOperation => Reply(await _cluster.GetOperationAsync(Decode<OperationQuery>(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetOperations => Reply(await _cluster.GetOperationsAsync(Decode<PageQuery>(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetNodes => Reply(await _cluster.GetNodesAsync(Decode<PageQuery>(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetGroups => Reply(await _cluster.GetGroupsAsync(Decode<PageQuery>(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetRanges => Reply(await _cluster.GetRangesAsync(Decode<PageQuery>(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetConfirmedSnapshot => Reply(await _cluster.GetConfirmedSnapshotAsync(Expected(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetSnapshot => Reply(await _cluster.GetSnapshotAsync(Expected(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetConfirmedTopology => Reply(await _cluster.GetConfirmedTopologyAsync(Expected(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetTopology => Reply(await _cluster.GetTopologyAsync(Expected(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetNode => Reply(await _cluster.GetNodeAsync(Decode<string>(payload), token).ConfigureAwait(false)),
        ClusterMethod.GetGroup => Reply(await (Expected(payload) is { } group ? _cluster.GetGroupAsync(group, token) : _cluster.GetMetadataGroupAsync(token)).ConfigureAwait(false)),
        ClusterMethod.GetPlacement => Reply(await _cluster.GetPlacementAsync(token).ConfigureAwait(false)),
        ClusterMethod.GetNodeLimits => Reply(await _cluster.GetNodeLimitsAsync(Decode<string>(payload), token).ConfigureAwait(false)),
        ClusterMethod.Capabilities => Reply(_cluster.Capabilities),
        ClusterMethod.Watch => await PollAsync(Decode<string>(payload), token).ConfigureAwait(false),
        _ => new BinaryResponse(FrameStatus.InvalidArgument),
    };

    private async ValueTask<BinaryResponse> PollAsync(string cursor, CancellationToken token)
    {
        if (_cluster.FindPlacement() is not { } worker)
            return new BinaryResponse(FrameStatus.FailedPrecondition);

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(token);
        timeout.CancelAfter(TimeSpan.FromMilliseconds(750));
        try
        {
            using var subscription = worker.Events.Subscribe(timeout.Token);
            var log = worker.Events.Log;
            var status = log.ReadNext(cursor, out var entry);
            if (status == ClusterEventLog.ReadStatus.CaughtUp)
            {
                await log.WaitForChangeAsync(cursor, timeout.Token).ConfigureAwait(false);
                status = log.ReadNext(cursor, out entry);
            }

            return status == ClusterEventLog.ReadStatus.InvalidCursor
                ? new BinaryResponse(FrameStatus.InvalidArgument)
                : Reply(worker.Events.Project(entry));
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested && timeout.IsCancellationRequested)
        {
            return Reply<ChangeEvent?>(null);
        }
        catch (InvalidOperationException)
        {
            return new BinaryResponse(FrameStatus.ResourceExhausted);
        }
    }
}
