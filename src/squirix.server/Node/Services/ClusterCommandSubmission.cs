using System;
using System.Threading;
using System.Threading.Tasks;
using Squirix.Networking.Scurry;
using Squirix.Server.Clustering;
using Squirix.Server.ClusterRuntime.Replication;
using Squirix.Server.Errors;

namespace Squirix.Server.Node.Services;

internal static class ClusterCommandSubmission
{
    internal static CommandCode? Failure(Exception error, bool dispatched) => error switch
    {
        SquirixException { Code: SquirixErrorCode.CommitOutcomeUnknown } => CommandCode.Unknown,
        ServerCallException call when StaleTermClassifier.IsStaleRoute(call) => CommandCode.NotCatalogLeader,
        ServerCallException { StatusCode: FrameStatus.Unavailable or FrameStatus.DeadlineExceeded or FrameStatus.Aborted } =>
            dispatched ? CommandCode.Unknown : CommandCode.QuorumUnavailable,
        _ => null,
    };

    internal static Task<CommandResult> SubmitAsync(this SquirixServer.ApplicationHandle handle, ICatalogEdit edit, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        return handle.FindPlacement() is { } worker
            ? worker.SubmitAsync(edit, token)
            : Task.FromResult(new CommandResult(CommandCode.DynamicClusterDisabled));
    }
}
