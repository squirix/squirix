using System;
using System.IO;
using System.Net.Http;
using System.Net.Sockets;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Cluster;
using Squirix.Server.Cluster.Dynamic;
using Squirix.Server.Errors;
using Squirix.Server.Node.Observability;
using Squirix.Server.Runtime.Contracts;
using Squirix.Transport.Wire;

namespace Squirix.Server.Node.Services;

/// <summary>One mutually authenticated hop. Never use the owner retry policy for a delegated command.</summary>
internal static class RespPeerTransport
{
    internal static void RequireAdmission(CatalogCheckpoint? view, string self, string peer, RespForwardFrame frame)
    {
        if (view is not { Ranges: not null, Membership: { } members } || members.ClusterId != view.ClusterId || frame.Hint.Range?.Cluster != view.ClusterId ||
            string.Equals(self, peer, StringComparison.Ordinal) || !members.Contains(self) || !members.Contains(peer))
            throw new ServerCallException(FrameStatus.PermissionDenied, "RESP forwarding requires an admitted peer in this cluster.");
    }

    internal static async Task<RespForwardReply> SendAsync(
        IServerClientPool peers, TimeProvider clock, string node, RespForwardFrame frame, CancellationToken token)
    {
        var budget = Budget(frame, clock, token);
        using var deadline = new TimedCancellation(budget.Budget, clock, token);
        using var channel = peers.LeaseChannel(node, deadline.Token);
        channel.Token.ThrowIfCancellationRequested();
        try
        {
            return await PeerDeadline.SendAsync(channel.Client, PeerOperation.RespForward, frame, RespForwardReply.Parser, budget, channel.Token)
                .ConfigureAwait(false);
        }
        catch (Exception error) when (frame.OperationId.Length != 0 && IsUncertain(error))
        {
            throw ServerOpContract.CommitOutcomeUnknown().ToServerCallException();
        }
    }

    internal static async Task<RespForwardReply> ReceiveAsync(
        RespForwardFrame frame, TimeProvider clock, Func<RespForwardFrame, CancellationToken, Task<RespForwardReply>> execute, CancellationToken token)
    {
        // The peer listener bounds token by the remaining transport budget. The dispatcher
        // also links the absolute RESP deadline while validating the original credentials.
        _ = Budget(frame, clock, token);
        try
        {
            return await execute(frame, token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (!token.IsCancellationRequested)
        {
            throw new ServerCallException(FrameStatus.DeadlineExceeded, "RESP forwarding deadline exceeded.");
        }
    }

    private static ServerDeadlineBudget Budget(RespForwardFrame frame, TimeProvider clock, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        var end = new DateTime(frame.DeadlineUtcTicks, DateTimeKind.Utc);
        var budget = ServerDeadlineBudget.Start(end, clock).CappedAt(RpcAttemptTimeout.OperationDeadline);
        return budget.Budget <= TimeSpan.Zero
            ? throw new ServerCallException(FrameStatus.DeadlineExceeded, "RESP forwarding deadline exceeded.")
            : budget;
    }

    private static bool IsUncertain(Exception error) => error switch
    {
        ServerCallException rpc => rpc.StatusCode is FrameStatus.Unavailable or FrameStatus.Cancelled or FrameStatus.DeadlineExceeded or
            FrameStatus.Internal or FrameStatus.DataLoss or FrameStatus.Unknown && !OwnerUnreachableFailure.IsConnectFailure(rpc.InnerException),
        OperationCanceledException or HttpRequestException or IOException or SocketException or InvalidDataException => true,
        _ => false,
    };
}
