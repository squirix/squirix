using System.Threading;
using System.Threading.Tasks;
using Squirix.Server.Clustering;

namespace Squirix.Server.Node.Services;

internal static class ClusterCommandSubmission
{
    internal static Task<CommandResult> SubmitAsync(this SquirixServer.ApplicationHandle handle, ICatalogEdit edit, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        return handle.FindPlacement() is { } worker
            ? worker.SubmitAsync(edit, token)
            : Task.FromResult(new CommandResult(CommandCode.DynamicClusterDisabled));
    }
}
