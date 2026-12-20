using System;
using System.IO;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Cluster.Transport;
using Squirix.Server.Errors;
using Squirix.Server.Runtime.Contracts;

namespace Squirix.Server.Node.Services;

/// <summary>Finds the elected participant and sends an exact handoff request through its authenticated channel.</summary>
internal sealed partial class CatalogHandoffPeerClient
{
    private static readonly TimeSpan ShortBudget = TimeSpan.FromSeconds(3);
    private static readonly TimeSpan ImageBudget = TimeSpan.FromSeconds(90);

    private readonly string _self;
    private readonly IGroupLeaderTable _leaders;
    private readonly IServerClientPool _peers;
    private readonly IHandoffPeerHandler _local;
    private readonly TimeProvider _clock;

    internal CatalogHandoffPeerClient(string self, IGroupLeaderTable leaders, IServerClientPool peers, IHandoffPeerHandler local, TimeProvider clock)
    {
        _self = self;
        _leaders = leaders;
        _peers = peers;
        _local = local;
        _clock = clock;
    }

    internal bool TargetMayReuseSource(CatalogGroupDirectory groups, HandoffInterval intent) =>
        groups.FindPlacement(intent.Source) is { } source && groups.FindPlacement(intent.Target) is { } target &&
        _leaders.TryGetLeader(target.StorageId, out var leader) && source.EffectiveVoters.AsSpan().Contains(leader.NodeId);

    internal async Task<HandoffPeerReceipt?> SendAsync(CatalogGroupDirectory groups, HandoffPeerRequest request, CancellationToken token)
    {
        var group = request.ForSource ? request.Intent.Source : request.Intent.Target;
        if (groups.FindPlacement(group) is not { } placement)
            return null;

        string? contacted = null;
        if (_leaders.TryGetLeader(placement.StorageId, out var route) && placement.EffectiveVoters.AsSpan().Contains(route.NodeId))
        {
            contacted = route.NodeId;
            if (await SendToNodeAsync(contacted, request, token).ConfigureAwait(false) is { } receipt)
                return receipt;
        }

        foreach (var member in placement.EffectiveVoters)
        {
            if (!string.Equals(contacted, member, StringComparison.Ordinal) && await SendToNodeAsync(member, request, token).ConfigureAwait(false) is { } receipt)
                return receipt;
        }

        return null;
    }

    private async Task<HandoffPeerReceipt?> SendToNodeAsync(string node, HandoffPeerRequest request, CancellationToken token)
    {
        using var budget = new CancellationTokenSource(request.Step is HandoffPeerStep.Capture or HandoffPeerStep.Plan ? ImageBudget : ShortBudget, _clock);
        using var attempt = CancellationTokenSource.CreateLinkedTokenSource(token, budget.Token);
        try
        {
            if (string.Equals(node, _self, StringComparison.Ordinal))
                return await _local.ExecuteAsync(node, request, attempt.Token).ConfigureAwait(false);

            using var channel = _peers.LeaseChannel(node, attempt.Token);
            return await channel.Client.SendAsync(PeerOperation.SlotHandoff, request, HandoffPeerReceipt.Parser, channel.Token).ConfigureAwait(false);
        }
        catch (ServerCallException error) when (error.StatusCode is FrameStatus.Unavailable or FrameStatus.FailedPrecondition or FrameStatus.DeadlineExceeded)
        {
            return null;
        }
        catch (ServerCallException error) when (error.StatusCode == FrameStatus.ResourceExhausted &&
            string.Equals(error.FindTrailer(StaleOwnerMarkers.ErrorCodeMetadataKey), SquirixErrorMapper.ToPublicCode(SquirixErrorCode.TooManyRequests), StringComparison.Ordinal))
        {
            // The participant is waiting for its local apply backlog. The worker retries the same durable attempt.
            token.ThrowIfCancellationRequested();
            return null;
        }
        catch (OperationCanceledException) when (budget.IsCancellationRequested && !token.IsCancellationRequested)
        {
            return null;
        }
        catch (Exception error) when (error is IOException or SocketException)
        {
            token.ThrowIfCancellationRequested();
            return null;
        }
    }
}
