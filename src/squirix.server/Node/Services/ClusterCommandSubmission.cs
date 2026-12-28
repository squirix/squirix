using System.Threading;
using System.Threading.Tasks;

namespace Squirix.Server.Node.Services;

internal static class ClusterCommandSubmission
{
    internal static Task<ClusterCommandResult> SubmitAsync(this SquirixServer.ApplicationHandle handle, ICatalogEdit edit, CancellationToken token)
    {
        token.ThrowIfCancellationRequested();
        return handle.FindPlacement() is { } worker
            ? worker.SubmitAsync(edit, token)
            : Task.FromResult(new ClusterCommandResult(ClusterCommandCode.DynamicClusterDisabled));
    }
}
